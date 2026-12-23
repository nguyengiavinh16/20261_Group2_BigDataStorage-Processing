"""Bronze (+ Kafka archive, DLQ) → gold.data_quality_daily, one row per (dt, source) (BAT-14, output O7).

    PYTHONPATH=batch/src python -m cg_batch.jobs.data_quality --date 2020-11-03 [--date ...]
    # cluster: submitted by the data_quality_daily DAG

Counts are recomputed from what is at rest with the SAME parsers as the Silver jobs (no prices needed), so a
re-run gives the same row and the table never depends on a job's log. Column definitions: cg_batch.quality.
1. binance_vision + live: cg_batch.jobs.bronze_to_silver_trades.trade_records_df.
2. binance_vision_klines_1m: kline_records_df.
3. aws_eth: Bronze tracked-token Parquet through cg_batch.onchain.transfer_records.
4. dlq.*: lines of bronze/kafka/dlq.<x>.v1/dt=<D>/ (archived by R2's ING-08), per source.
5. MERGE on (dt, source): re-running a day replaces its rows.
"""

import argparse
import logging
import time
from datetime import date

from cg_batch import onchain, quality
from cg_batch.jobs.bronze_to_silver_trades import kline_records_df, trade_records_df
from cg_batch.spark_io import list_keys, merge_into, pandas_records, spark_schema, to_frames
from cg_batch.spark_session import bronze_uri, get_spark
from cg_batch.storage import s3_client
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.reference import token_registry
from cryptoguard_common.timeutil import US_PER_SECOND, now_us

log = get_logger("cg_batch.jobs.data_quality")
DQ_SCHEMA = (
    "dt string, source string, records_in bigint, records_valid bigint, duplicates bigint, "
    "schema_errors bigint, unknown_symbols bigint, gaps bigint, late_events bigint, dlq_count bigint, "
    "p95_ingest_lag_ms double, computed_at_ts_us bigint"
)


def _counts(sf, records, key: str):
    """records_in, records_valid, distinct_valid, schema_errors, unknown_symbols per (dt, source)."""
    reason = sf.col("reject_reason")
    return records.groupBy("dt", "source").agg(
        sf.count("*").alias("records_in"),
        sf.sum(reason.isNull().cast("long")).alias("records_valid"),
        sf.countDistinct(sf.when(reason.isNull(), sf.col(key))).alias("distinct_valid"),
        sf.sum(reason.isin(*quality.SCHEMA_REASONS).cast("long")).alias("schema_errors"),
        sf.sum(reason.isin(*quality.UNKNOWN_REASONS).cast("long")).alias("unknown_symbols"),
    )


def trade_quality(records, allowed_lateness_s: int) -> list[dict]:
    from pyspark.sql import Window
    from pyspark.sql import functions as sf

    # used by three aggregates: parsing a full day of Bronze for each of them OOM-killed a 2 GB executor
    records = records.persist()
    lag_us = sf.col("ingest_ts_us") - sf.col("event_ts_us")
    valid = records.where(sf.col("reject_reason").isNull())
    live = (
        valid.where(sf.col("source") == "live")
        .groupBy("dt", "source")
        .agg(
            sf.sum((lag_us > allowed_lateness_s * US_PER_SECOND).cast("long")).alias("late_events"),
            (sf.percentile_approx(lag_us, 0.95) / 1000.0).alias("p95_ingest_lag_ms"),
        )
    )
    ids = (
        valid.where(sf.col("exchange") == "binance")
        .select("dt", "source", "symbol", sf.col("trade_id").cast("long").alias("id"))
        .where(sf.col("id").isNotNull())
        .distinct()
    )
    w = Window.partitionBy("dt", "source", "symbol").orderBy("id")
    gaps = (
        ids.withColumn("prev", sf.lag("id").over(w))
        .groupBy("dt", "source")
        .agg(sf.sum(sf.greatest(sf.col("id") - sf.col("prev") - 1, sf.lit(0))).alias("gaps"))
    )
    out = _counts(sf, records, "event_id").join(gaps, ["dt", "source"], "left")
    rows = [r.asDict() for r in out.join(live, ["dt", "source"], "left").collect()]
    records.unpersist()
    return rows


def kline_quality(records) -> list[dict]:
    from pyspark.sql import functions as sf

    keyed = records.withColumn("key", sf.concat_ws(":", "asset", "minute_ts_us"))
    minutes = (
        records.where(sf.col("reject_reason").isNull())
        .groupBy("dt", "source", "asset")
        .agg(sf.countDistinct("minute_ts_us").alias("m"))
        .groupBy("dt", "source")
        .agg(
            sf.sum(sf.greatest(sf.lit(quality.MINUTES_PER_DAY) - sf.col("m"), sf.lit(0))).alias(
                "gaps"
            )
        )
    )
    out = _counts(sf, keyed, "key").join(minutes, ["dt", "source"], "left")
    return [r.asDict() for r in out.collect()]


def onchain_quality(spark, cfg: dict, s3, days: list[str]) -> list[dict]:
    from pyspark.sql import functions as sf

    st = cfg["storage"]
    uris = [
        f"s3a://{st['bucket']}/{onchain.bronze_prefix(cfg, d)}"
        for d in days
        if any(
            k.endswith(".parquet")
            for k in list_keys(s3, st["bucket"], onchain.bronze_prefix(cfg, d))
        )
    ]
    if not uris:
        return []
    tokens = onchain.tracked_tokens(token_registry())

    def parse(batches):
        for pdf in batches:
            for day, part in pdf.groupby("dt", sort=False):
                recs = onchain.transfer_records(
                    pandas_records(part), tokens=tokens, prices={}, ingest_ts_us=0
                )
                yield from to_frames(recs, onchain.OUT_FIELDS, day)

    raw = spark.read.parquet(*uris).select(
        *[c for c in onchain.IN_FIELDS if c != "block_ts_us"],
        sf.expr("unix_micros(block_timestamp)").alias("block_ts_us"),
        sf.regexp_extract(sf.input_file_name(), r"date=(\d{4}-\d{2}-\d{2})", 1).alias("dt"),
    )
    records = raw.mapInPandas(parse, spark_schema(onchain.OUT_FIELDS)).withColumn(
        "source", sf.lit(onchain.SOURCE)
    )
    return [r.asDict() for r in _counts(sf, records, "event_id").collect()]


def dlq_counts(spark, cfg: dict, s3, days: list[str]) -> list[dict]:
    from pyspark.sql import functions as sf

    st = cfg["storage"]
    out = []
    for topic in sorted(quality.DLQ_TOPICS):
        for d in days:
            prefix = f"{st['bronze_prefix']}/kafka/{topic}/dt={d}/"
            if next(list_keys(s3, st["bucket"], prefix), None) is None:
                continue
            path = bronze_uri(cfg, "kafka", topic, f"dt={d}", "hour=*", "*.jsonl.gz")
            n = spark.read.text(path).where(sf.length("value") > 0).count()
            out.append({"dt": d, "topic": topic, "n": n})
    return out


def to_rows(aggs: list[dict], computed_at_ts_us: int) -> list[dict]:
    keys = ("schema_errors", "unknown_symbols", "gaps", "late_events", "p95_ingest_lag_ms")
    return [
        quality.dq_row(
            a["dt"],
            a["source"],
            records_in=int(a["records_in"]),
            records_valid=int(a["records_valid"] or 0),
            distinct_valid=int(a["distinct_valid"] or 0),
            computed_at_ts_us=computed_at_ts_us,
            **{k: a[k] for k in keys if a.get(k) is not None},
        )
        for a in aggs
    ]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Bronze/DLQ → gold.data_quality_daily")
    parser.add_argument("--date", action="append", required=True, help="YYYY-MM-DD (repeatable)")
    args = parser.parse_args(argv)
    days = sorted({date.fromisoformat(d).isoformat() for d in args.date})

    from pyspark.sql import functions as sf

    started = time.monotonic()
    cfg = load_config()
    catalog = cfg["iceberg"]["catalog_name"]
    s3 = s3_client(cfg)
    spark = get_spark("cg-data-quality", cfg)
    computed_at = now_us()
    lateness = int(cfg["detector"]["allowed_lateness_seconds"])

    aggs: list[dict] = []
    trades, _, _ = trade_records_df(spark, cfg, s3, days, [], {})
    if trades is not None:
        aggs += trade_quality(trades, lateness)
    klines, _ = kline_records_df(spark, cfg, s3, days)
    if klines is not None:
        aggs += kline_quality(klines)
    aggs += onchain_quality(spark, cfg, s3, days)
    rows = quality.add_dlq(
        to_rows([a for a in aggs if a["dt"] in days], computed_at),
        dlq_counts(spark, cfg, s3, days),
        computed_at_ts_us=computed_at,
    )
    merged = 0
    if rows:
        src = spark.createDataFrame(rows, DQ_SCHEMA).withColumn("dt", sf.to_date("dt"))
        merged = merge_into(
            spark,
            f"{catalog}.gold.data_quality_daily",
            src,
            "t.dt = s.dt AND t.source = s.source",
            when_matched="WHEN MATCHED THEN UPDATE SET *",
        )
    log_kv(
        log,
        logging.INFO,
        "data quality merged",
        job="data_quality",
        days=days,
        rows_in=sum(r["records_in"] for r in rows),
        rows_out=merged,
        rows_rejected=sum(r["schema_errors"] + r["unknown_symbols"] for r in rows),
        report=rows,
        duration_s=round(time.monotonic() - started, 1),
    )
    spark.stop()


if __name__ == "__main__":
    main()
