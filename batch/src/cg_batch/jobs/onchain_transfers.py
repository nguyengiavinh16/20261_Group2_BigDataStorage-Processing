"""AWS Public Blockchain ETH token_transfers → Bronze (tracked tokens) → silver.onchain_transfers (BAT-07).

    PYTHONPATH=batch/src python -m cg_batch.jobs.onchain_transfers --date 2026-11-20
    # cluster: submitted by the aws_eth_transfers_daily DAG after it archived the day's ETHUSDT klines

1. Bronze: if bronze/aws_eth/token_transfers/date=<D>/ is empty, read s3://aws-public-blockchain/v1.0/eth/
   token_transfers/date=<D>/ anonymously (≈ 352 MB, 3.7 M rows), keep the tracked tokens of
   token_registry.csv and write them once as Parquet (raw columns, never rewritten). The 352 MB stream goes
   through the Spark executor, not through Airflow, and Bronze only stores the useful subset.
2. ETH USD prices: Bronze klines_1m of D-1..D → silver.minute_price (same code as BAT-04), then broadcast.
3. mapInPandas: cg_batch.onchain.transfer_records (address normalisation, decimals, USD as of the minute).
4. MERGE INTO silver.onchain_transfers on event_id (+ day filter); a re-run inserts 0 rows and fills
   amount_usd that was null because the price arrived later.
"""

import argparse
import logging
import time
from datetime import date, timedelta

from cg_batch import onchain
from cg_batch.jobs.bronze_to_silver_trades import load_minute_prices
from cg_batch.sources.aws_eth import BUCKET, partition_prefix
from cg_batch.spark_io import (
    day_predicate,
    list_keys,
    merge_into,
    minute_prices,
    pandas_records,
    spark_schema,
    to_frames,
)
from cg_batch.spark_session import get_spark
from cg_batch.storage import s3_client
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.reference import token_registry
from cryptoguard_common.timeutil import now_us

log = get_logger("cg_batch.jobs.onchain_transfers")


def check_budget(days: list[str], cfg: dict, allow_over_budget: bool = False) -> None:
    limit = int(cfg.get("data_budget", {}).get("max_eth_days", 1))
    if len(days) > limit and not allow_over_budget:
        raise ValueError(f"{len(days)} ETH days > data_budget.max_eth_days={limit}")


def price_days(days: list[str]) -> list[str]:
    """Days whose minute prices are needed (the day before too: PRICE_LOOKBACK crosses midnight)."""
    out = set(days)
    out.update((date.fromisoformat(d) - timedelta(days=1)).isoformat() for d in days)
    return sorted(out)


def ensure_bronze(spark, cfg: dict, s3, day: str, tracked: list[str]) -> dict:
    """Copy one AWS day (tracked tokens only) into Bronze unless it is already there."""
    from pyspark.sql import functions as sf

    st = cfg["storage"]
    prefix = onchain.bronze_prefix(cfg, day)
    uri = f"s3a://{st['bucket']}/{prefix}"
    if any(k.endswith(".parquet") for k in list_keys(s3, st["bucket"], prefix)):
        return {"day": day, "status": "exists", "uri": uri}
    src = f"s3a://{BUCKET}/{partition_prefix('token_transfers', day)}"
    raw = spark.read.parquet(src)
    kept = raw.where(sf.lower(sf.col("token_address")).isin(tracked))
    kept.coalesce(1).write.mode("errorifexists").parquet(uri)
    return {"day": day, "status": "written", "uri": uri, "source": src}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="AWS ETH token_transfers → silver.onchain_transfers"
    )
    parser.add_argument("--date", action="append", required=True, help="YYYY-MM-DD (repeatable)")
    parser.add_argument("--allow-over-budget", action="store_true")
    args = parser.parse_args(argv)
    days = sorted({date.fromisoformat(d).isoformat() for d in args.date})

    from pyspark.sql import functions as sf

    started = time.monotonic()
    cfg = load_config()
    check_budget(days, cfg, args.allow_over_budget)
    catalog = cfg["iceberg"]["catalog_name"]
    s3 = s3_client(cfg)
    spark = get_spark("cg-onchain-transfers", cfg)
    tokens = onchain.tracked_tokens(token_registry())

    bronze = [ensure_bronze(spark, cfg, s3, d, sorted(tokens)) for d in days]
    prices_loaded = load_minute_prices(spark, cfg, s3, price_days(days))
    prices = spark.sparkContext.broadcast(
        {k: v for k, v in minute_prices(spark, catalog, price_days(days)).items() if k[0] == "ETH"}
    )
    ingest_ts_us = now_us()

    def parse(batches):
        for pdf in batches:
            rows = pandas_records(pdf)
            recs = onchain.transfer_records(
                rows, tokens=tokens, prices=prices.value, ingest_ts_us=ingest_ts_us
            )
            yield from to_frames(recs, onchain.OUT_FIELDS)

    raw = spark.read.parquet(*[b["uri"] for b in bronze]).select(
        *[c for c in onchain.IN_FIELDS if c != "block_ts_us"],
        sf.expr("unix_micros(block_timestamp)").alias("block_ts_us"),
    )
    records = (
        raw.mapInPandas(parse, spark_schema(onchain.OUT_FIELDS, extra=()))
        .withColumn("dt", sf.date_format(sf.expr("timestamp_micros(block_ts_us)"), "yyyy-MM-dd"))
        .persist()
    )
    report = [
        r.asDict()
        for r in records.groupBy("dt", "reject_reason", "token_symbol")
        .agg(
            sf.count("*").alias("n"),
            sf.sum(sf.col("amount_usd").isNull().cast("long")).alias("usd_missing"),
            sf.round(sf.sum("amount_usd"), 0).alias("usd_total"),
        )
        .orderBy("dt", "reject_reason", "token_symbol")
        .collect()
    ]
    valid = records.where(sf.col("reject_reason").isNull())
    duplicates = valid.count() - valid.dropDuplicates(["event_id"]).count()
    src = (
        valid.dropDuplicates(["event_id"])
        .withColumn("block_ts", sf.expr("timestamp_micros(block_ts_us)"))
        .select(*onchain.SILVER_FIELDS[:4], "block_ts", *onchain.SILVER_FIELDS[4:])
    )
    inserted = merge_into(
        spark,
        f"{catalog}.silver.onchain_transfers",
        src,
        "t.event_id = s.event_id AND " + day_predicate("t.block_ts", days),
        when_matched=(
            "WHEN MATCHED AND t.amount_usd IS NULL AND s.amount_usd IS NOT NULL "
            "THEN UPDATE SET t.amount_usd = s.amount_usd"
        ),
    )
    records.unpersist()
    rows_in = sum(r["n"] for r in report)
    rejected = sum(r["n"] for r in report if r["reject_reason"])
    log_kv(
        log,
        logging.INFO,
        "onchain transfers merged",
        job="onchain_transfers",
        days=days,
        bronze=bronze,
        klines_files=prices_loaded["files"],
        eth_minutes=len(prices.value),
        rows_in=rows_in,
        rows_out=inserted,
        rows_rejected=rejected,
        duplicates=duplicates,
        report=report,
        duration_s=round(time.monotonic() - started, 1),
    )
    spark.stop()


if __name__ == "__main__":
    main()
