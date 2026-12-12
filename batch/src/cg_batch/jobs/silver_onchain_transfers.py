"""Bronze AWS ETH token_transfers -> cg.silver.onchain_transfers (BAT-07).

Preserves `amount_raw` as decimal string (arbitrary precision uint256), leaves `amount=null` for tokens
outside token_registry.csv (counting unknown tokens), and performs an as-of join with cg.silver.minute_price.
"""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timedelta, timezone
from typing import Any

from cg_batch.bronze_store import BronzeStore, validate_date_str
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.reference import token_registry

log = get_logger("cg_batch.jobs.silver_onchain_transfers")

DEFAULT_AWS_COLUMN_CANDIDATES: dict[str, tuple[str, ...]] = {
    "token_address": (
        os.environ.get("AWS_ETH_COL_TOKEN_ADDRESS", "token_address"),
        "contract_address",
        "address",
    ),
    "from_address": (
        os.environ.get("AWS_ETH_COL_FROM_ADDRESS", "from_address"),
        "sender",
        "from",
    ),
    "to_address": (
        os.environ.get("AWS_ETH_COL_TO_ADDRESS", "to_address"),
        "recipient",
        "to",
    ),
    "value": (
        os.environ.get("AWS_ETH_COL_VALUE", "value"),
        "raw_value",
        "quantity",
        "value_string",
    ),
    "tx_hash": (
        os.environ.get("AWS_ETH_COL_TX_HASH", "transaction_hash"),
        "tx_hash",
        "hash",
    ),
    "log_index": (
        os.environ.get("AWS_ETH_COL_LOG_INDEX", "log_index"),
        "evt_index",
    ),
    "block_number": (
        os.environ.get("AWS_ETH_COL_BLOCK_NUMBER", "block_number"),
        "block_num",
    ),
    "block_timestamp": (
        os.environ.get("AWS_ETH_COL_BLOCK_TIMESTAMP", "block_timestamp"),
        "block_ts",
        "timestamp",
    ),
}


def resolve_aws_columns(
    actual_columns: list[str],
    overrides: dict[str, str] | None = None,
) -> dict[str, str]:
    """Map canonical keys to the actual Parquet column names (handles AWS schema variations)."""
    lower_to_actual = {c.lower(): c for c in actual_columns}
    resolved: dict[str, str] = {}
    ovr = overrides or {}
    for canonical_key, candidates in DEFAULT_AWS_COLUMN_CANDIDATES.items():
        search_list = (ovr[canonical_key], *candidates) if canonical_key in ovr else candidates
        found = None
        for cand in search_list:
            if cand and cand.lower() in lower_to_actual:
                found = lower_to_actual[cand.lower()]
                break
        if found is None:
            raise ValueError(
                f"Cannot find column for {canonical_key!r} in Parquet schema {actual_columns}"
            )
        resolved[canonical_key] = found
    return resolved


def run_silver_onchain_transfers(
    date_str: str,
    *,
    local_dir: str | None = None,
    column_overrides: dict[str, str] | None = None,
    tracked_only: bool = True,
    cfg: dict | None = None,
) -> dict[str, Any]:
    from pyspark.sql import functions as F  # noqa: N812
    from pyspark.sql.window import Window

    c = cfg or load_config()
    d = validate_date_str(date_str)
    day_start = datetime.fromisoformat(f"{d}T00:00:00+00:00")
    lookback_us = int((day_start - timedelta(days=1)).timestamp() * 1_000_000)
    day_end_us = int((day_start + timedelta(days=1)).timestamp() * 1_000_000)

    store = BronzeStore(c, local_dir=local_dir)
    prefix = f"{store.bronze_prefix}/aws_eth/token_transfers/date={d}/"
    parquet_keys = [k for k in store.list_keys(prefix) if k.lower().endswith(".parquet")]
    if not parquet_keys:
        return {"date": d, "rows_out": 0, "unknown_tokens": 0}

    spark = get_spark(f"cg-silver-onchain-{d}", c)
    raw_df = spark.read.parquet(*[store.uri_for(k) for k in parquet_keys])
    cols = resolve_aws_columns(raw_df.columns, overrides=column_overrides)

    reg_rows = [
        {
            "token_address": addr,
            "token_symbol": info.token_symbol,
            "decimals": info.decimals,
            "usd_pegged": info.usd_pegged,
            "tracked": info.tracked,
        }
        for addr, info in token_registry().items()
    ]
    reg_df = spark.createDataFrame(reg_rows)
    if tracked_only:
        reg_df = reg_df.filter(F.col("tracked"))

    ts_col = F.col(f"`{cols['block_timestamp']}`").cast("timestamp")
    block_ts_us = (F.unix_timestamp(ts_col) * F.lit(1_000_000)).cast("long")
    raw_val_str = F.trim(F.col(f"`{cols['value']}`").cast("string"))

    base_df = raw_df.select(
        F.lower(F.trim(F.col(f"`{cols['token_address']}`").cast("string"))).alias("token_address"),
        F.lower(F.trim(F.col(f"`{cols['from_address']}`").cast("string"))).alias("from_address"),
        F.lower(F.trim(F.col(f"`{cols['to_address']}`").cast("string"))).alias("to_address"),
        raw_val_str.alias("amount_raw"),
        F.lower(F.trim(F.col(f"`{cols['tx_hash']}`").cast("string"))).alias("tx_hash"),
        F.col(f"`{cols['log_index']}`").cast("int").alias("log_index"),
        F.col(f"`{cols['block_number']}`").cast("long").alias("block_number"),
        ts_col.alias("block_ts"),
        block_ts_us.alias("block_ts_us"),
    ).filter(F.col("amount_raw").isNotNull() & (F.col("amount_raw") != "0"))

    join_how = "inner" if tracked_only else "left"
    joined_df = base_df.join(F.broadcast(reg_df), on="token_address", how=join_how)
    unknown_count = joined_df.filter(F.col("token_symbol").isNull()).count()

    joined_df = (
        joined_df.withColumn(
            "amount",
            F.when(
                F.col("decimals").isNotNull(),
                F.col("amount_raw").cast("double") / F.pow(F.lit(10.0), F.col("decimals")),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "event_id",
            F.concat_ws(":", F.lit("eth"), F.col("tx_hash"), F.col("log_index").cast("string")),
        )
        .withColumn("_transfer_min_us", (F.col("block_ts_us") / F.lit(60_000_000)).cast("long") * F.lit(60_000_000))
    )

    dedup_win = Window.partitionBy("event_id").orderBy(F.col("block_number").desc())
    joined_df = joined_df.withColumn("_rn", F.row_number().over(dedup_win)).filter(F.col("_rn") == 1).drop("_rn")

    distinct_mins = (
        joined_df.filter((~F.coalesce(F.col("usd_pegged"), F.lit(False))) & F.col("token_symbol").isNotNull())
        .select(F.col("token_symbol").alias("_q_asset"), F.col("_transfer_min_us"))
        .distinct()
    )
    price_df = (
        spark.table("cg.silver.minute_price")
        .filter((F.col("minute_ts_us") >= F.lit(lookback_us)) & (F.col("minute_ts_us") < F.lit(day_end_us)))
        .select(
            F.col("asset").alias("_p_asset"),
            F.col("minute_ts_us").alias("_p_min_us"),
            F.col("price_usd").alias("_matched_price"),
        )
    )
    asof_win = Window.partitionBy("_q_asset", "_transfer_min_us").orderBy(F.col("_p_min_us").desc())
    asof_lookup = (
        distinct_mins.join(
            price_df,
            on=(F.col("_q_asset") == F.col("_p_asset")) & (F.col("_p_min_us") <= F.col("_transfer_min_us")),
            how="left",
        )
        .withColumn("_asof_rn", F.row_number().over(asof_win))
        .filter(F.col("_asof_rn") == 1)
        .select(
            F.col("_q_asset").alias("token_symbol"),
            F.col("_transfer_min_us"),
            F.col("_matched_price"),
        )
    )

    out_df = (
        joined_df.join(asof_lookup, on=["token_symbol", "_transfer_min_us"], how="left")
        .withColumn(
            "amount_usd",
            F.when(F.col("usd_pegged"), F.col("amount"))
            .when(F.col("_matched_price").isNotNull(), F.col("amount") * F.col("_matched_price"))
            .otherwise(F.lit(None).cast("double")),
        )
        .select(
            F.col("event_id"),
            F.lit("eth").alias("chain"),
            F.col("block_number"),
            F.col("block_ts_us"),
            F.col("block_ts"),
            F.col("tx_hash"),
            F.col("log_index"),
            F.col("token_address"),
            F.col("token_symbol"),
            F.col("from_address"),
            F.col("to_address"),
            F.col("amount_raw"),
            F.col("amount"),
            F.col("amount_usd"),
            F.lit("confirmed").alias("status"),
        )
    )

    out_df.createOrReplaceTempView("_stg_silver_onchain")
    spark.sql(
        """
        MERGE INTO cg.silver.onchain_transfers AS t
        USING _stg_silver_onchain AS s
        ON t.event_id = s.event_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    rows_out = int(out_df.count())
    _ = timezone.utc
    summary = {"date": d, "rows_out": rows_out, "unknown_tokens": int(unknown_count)}
    log_kv(log, 20, "silver_onchain_transfers complete", **summary)
    return summary


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Bronze AWS ETH -> cg.silver.onchain_transfers")
    parser.add_argument("--date", required=True)
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--include-untracked", action="store_true")
    args = parser.parse_args(argv)
    run_silver_onchain_transfers(
        args.date, local_dir=args.local_dir, tracked_only=not args.include_untracked
    )


if __name__ == "__main__":
    main()
