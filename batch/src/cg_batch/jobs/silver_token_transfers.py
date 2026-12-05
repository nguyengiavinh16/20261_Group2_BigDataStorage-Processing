"""Bronze AWS ETH token_transfers Parquet -> cg.silver.onchain_transfers."""

from __future__ import annotations

import argparse
from typing import Any

from cg_batch.s3 import validate_date_str
from cg_batch.spark_session import bronze_uri, get_spark
from cryptoguard_common.config import load_config

DEFAULT_COLUMN_CANDIDATES: dict[str, tuple[str, ...]] = {
    "token_address": ("token_address", "contract_address", "address"),
    "from_address": ("from_address", "sender", "from"),
    "to_address": ("to_address", "recipient", "to"),
    "value": ("value", "raw_value", "quantity", "value_string"),
    "tx_hash": ("transaction_hash", "tx_hash", "hash"),
    "log_index": ("log_index", "evt_index"),
    "block_number": ("block_number", "block_num"),
    "block_timestamp": ("block_timestamp", "block_ts", "timestamp"),
}


def resolve_aws_columns(actual_columns: list[str]) -> dict[str, str]:
    lower_map = {c.lower(): c for c in actual_columns}
    resolved: dict[str, str] = {}
    for key, cands in DEFAULT_COLUMN_CANDIDATES.items():
        found = next((lower_map[c.lower()] for c in cands if c.lower() in lower_map), None)
        if found is None:
            raise ValueError(f"Missing column for {key} in {actual_columns}")
        resolved[key] = found
    return resolved


def parse_raw_token_amount(raw_val: Any, decimals: int) -> float | None:
    if raw_val is None:
        return None
    s = str(raw_val).strip()
    if not s:
        return None
    val_int = int(s, 16) if s.lower().startswith("0x") else int(float(s))
    return float(val_int) / (10**decimals)


def main() -> None:
    from pyspark.sql import functions as F

    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    args = parser.parse_args()
    d = validate_date_str(args.date)
    cfg = load_config()
    spark = get_spark(f"cg-silver-onchain-{d}", cfg)
    df = spark.read.parquet(bronze_uri(cfg, "aws_eth", "token_transfers", f"date={d}", "*.parquet"))
    cols = resolve_aws_columns(df.columns)
    norm = df.select(
        F.concat_ws(":", F.lit("eth"), F.lower(F.col(cols["tx_hash"])), F.col(cols["log_index"]).cast("string")).alias("event_id"),
        F.lit("eth").alias("chain"),
        F.col(cols["block_number"]).cast("bigint").alias("block_number"),
        (F.unix_timestamp(F.col(cols["block_timestamp"])) * F.lit(1_000_000)).alias("block_ts_us"),
        F.col(cols["block_timestamp"]).cast("timestamp").alias("block_ts"),
        F.lower(F.col(cols["tx_hash"])).alias("tx_hash"),
        F.col(cols["log_index"]).cast("int").alias("log_index"),
        F.lower(F.col(cols["token_address"])).alias("token_address"),
        F.lower(F.col(cols["from_address"])).alias("from_address"),
        F.lower(F.col(cols["to_address"])).alias("to_address"),
        F.col(cols["value"]).cast("string").alias("amount_raw"),
        F.lit("confirmed").alias("status"),
    )
    norm.writeTo("cg.silver.onchain_transfers").overwritePartitions()


if __name__ == "__main__":
    main()
