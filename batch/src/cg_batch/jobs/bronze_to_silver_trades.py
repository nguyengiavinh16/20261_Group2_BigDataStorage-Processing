"""Bronze → silver.minute_price + silver.trades for a set of days (BAT-04).

    # host, Spark local mode (MinIO localhost:30900, Postgres localhost:30432, values from .env)
    PYTHONPATH=batch/src python -m cg_batch.jobs.bronze_to_silver_trades --date 2020-11-03 [--date ...] \
        [--symbol GTOBTC ...]
    # cluster: submitted by the binance_vision_daily DAG (cg_batch.spark_k8s), same arguments

1. klines_1m files of those days (any symbol) → silver.minute_price, MERGE on (asset, minute_ts_us).
2. USD prices of those days read back from silver.minute_price and broadcast (a few thousand rows per asset
   and day; switch to a join if a backfill ever makes this large).
3. trades files of those days (all symbols, or only --symbol) and, if present, the Kafka archive
   bronze/kafka/canonical.trades.v1/dt=<day>/ (ING-08 jsonl.gz) → mapInPandas(cg_batch.silver) → dedup on
   event_id → MERGE INTO silver.trades: a new event_id is inserted; an existing row is kept as is, except that
   a null quote_qty_usd is filled in once the price is known. Re-running the same days inserts nothing.
4. Write-Audit-Publish (BAT-16): step 3 writes to an Iceberg branch, audit_silver measures it, and main is
   the same rows are MERGEd into main only if cg_batch.audit finds nothing. Otherwise the job fails, readers keep
   the old data and the branch stays readable 7 days: SELECT … FROM cg.silver.trades.branch_<name>. Not a
   fast_forward: the streaming job commits to main every minute, so main is never an ancestor of the branch.
5. One log line with counts per day and source (records_in, valid, rejected by reason, usd_missing) plus
   in-batch duplicates and rows inserted: the inputs of gold.data_quality_daily (BAT-14).
"""

import argparse
import hashlib
import logging
import time
from collections import defaultdict
from collections.abc import Iterable
from datetime import date

from cg_batch import audit, silver
from cg_batch.spark_io import (
    day_predicate,
    list_keys,
    merge_into,
    minute_prices,
    spark_schema,
    to_frames,
)
from cg_batch.spark_session import bronze_uri, get_spark
from cg_batch.storage import s3_client
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.timeutil import now_us

log = get_logger("cg_batch.jobs.bronze_to_silver_trades")

SPOT = "binance_vision/spot"
LIVE_TOPIC = "canonical.trades.v1"


def select_keys(keys: Iterable[str], days: Iterable[str], symbols: Iterable[str] = ()) -> list[str]:
    """Bronze binance.vision keys whose day is in `days` (and symbol in `symbols` when given)."""
    wanted_days, wanted_symbols = set(days), set(symbols)
    out = []
    for key in keys:
        try:
            _, native, day = silver.parse_bronze_key(key)
        except ValueError:
            continue
        if day in wanted_days and (not wanted_symbols or native in wanted_symbols):
            out.append(key)
    return sorted(out)


def quality_report(rows: Iterable[dict]) -> list[dict]:
    """Aggregated (dt, source, reject_reason, n, usd_missing) rows → one dict per (dt, source)."""
    out: dict[tuple[str, str], dict] = {}
    for r in rows:
        key = (r["dt"], r["source"] or "unknown")
        entry = out.setdefault(
            key,
            {
                "dt": key[0],
                "source": key[1],
                "records_in": 0,
                "records_valid": 0,
                "rejected": defaultdict(int),
                "usd_missing": 0,
            },
        )
        entry["records_in"] += r["n"]
        if r["reject_reason"] is None:
            entry["records_valid"] += r["n"]
            entry["usd_missing"] += r["usd_missing"] or 0
        else:
            entry["rejected"][r["reject_reason"]] += r["n"]
    return [v | {"rejected": dict(v["rejected"])} for _, v in sorted(out.items())]


# ----------------------------------------------------------------------------------------------- Spark


def _bronze_files(cfg: dict, s3, dataset: str, days: list[str], symbols: list[str]) -> list[str]:
    st = cfg["storage"]
    base = f"{st['bronze_prefix']}/{SPOT}/{dataset}/"
    prefixes = [f"{base}{s}/" for s in symbols] if symbols else [base]
    keys = [k for p in prefixes for k in list_keys(s3, st["bucket"], p)]
    return [f"s3a://{st['bucket']}/{k}" for k in select_keys(keys, days, symbols)]


def _live_days(cfg: dict, s3, days: list[str]) -> list[str]:
    st, name = cfg["storage"], topic(LIVE_TOPIC)["name"]
    return [
        d
        for d in days
        if next(list_keys(s3, st["bucket"], f"{st['bronze_prefix']}/kafka/{name}/dt={d}/"), None)
    ]


FILL_USD = (
    "WHEN MATCHED AND t.quote_qty_usd IS NULL AND s.quote_qty_usd IS NOT NULL "
    "THEN UPDATE SET t.quote_qty_usd = s.quote_qty_usd"
)


def audit_branch(days: list[str], symbols: list[str]) -> str:
    """Same arguments → same branch, so a retry replaces the branch of the failed attempt."""
    return "audit_" + hashlib.sha1(repr((days, sorted(symbols))).encode()).hexdigest()[:10]


def audit_silver(spark, table: str, branch: str, days: list[str]) -> dict:
    """What cg_batch.audit needs to know about the days just written, on the branch and on main."""
    where = day_predicate("event_ts", days)
    bad = " OR ".join(
        f"{c} IS NULL OR isnan({c}) OR {c} <= 0 OR {c} = double('Infinity')"
        for c in ("price", "qty")
    )
    return (
        spark.sql(
            f"SELECT count(*) AS branch_rows, count(*) - count(DISTINCT event_id) AS duplicate_ids,"
            f" count_if({bad}) AS bad_values,"
            f" (SELECT count(*) FROM {table} WHERE {where}) AS main_rows"
            f" FROM {table}.branch_{branch} WHERE {where}"
        )
        .first()
        .asDict()
    )


def start_branch(spark, table: str, branch: str) -> None:
    # not CREATE OR REPLACE: Iceberg refuses to replace while main is still empty (first load that failed)
    spark.sql(f"ALTER TABLE {table} DROP BRANCH IF EXISTS {branch}")
    spark.sql(f"ALTER TABLE {table} CREATE BRANCH {branch} RETAIN 7 DAYS")


def publish_branch(spark, table: str, branch: str, src, on: str, *, when_matched: str = "") -> int:
    """MERGE the audited rows into main (idempotent, so it works while the stream commits), drop the branch."""
    inserted = merge_into(spark, table, src, on, when_matched=when_matched)
    spark.sql(f"ALTER TABLE {table} DROP BRANCH {branch}")
    return inserted


def _counts(records) -> list[dict]:
    from pyspark.sql import functions as sf

    has_usd = "quote_qty_usd" in records.columns
    missing = sf.col("quote_qty_usd").isNull().cast("long") if has_usd else sf.lit(0)
    return quality_report(
        r.asDict()
        for r in records.groupBy("dt", "source", "reject_reason")
        .agg(sf.count("*").alias("n"), sf.sum(missing).alias("usd_missing"))
        .collect()
    )


def kline_records_df(spark, cfg: dict, s3, days: list[str]):
    """(PRICE_OUT_FIELDS + dt records of every Bronze klines_1m file of those days, number of files)."""
    paths = _bronze_files(cfg, s3, "klines_1m", days, [])
    if not paths:
        return None, 0

    def parse(batches):
        for pdf in batches:
            for path, content in zip(pdf["path"], pdf["content"], strict=True):
                _, native, day = silver.parse_bronze_key(path)
                recs = silver.minute_price_records(bytes(content), native)
                yield from to_frames(recs, silver.PRICE_OUT_FIELDS, day)

    records = (
        spark.read.format("binaryFile")
        .load(paths)
        .select("path", "content")
        .mapInPandas(parse, spark_schema(silver.PRICE_OUT_FIELDS))
    )
    return records, len(paths)


def load_minute_prices(spark, cfg: dict, s3, days: list[str]) -> dict:
    from pyspark.sql import functions as sf

    catalog = cfg["iceberg"]["catalog_name"]
    records, n_files = kline_records_df(spark, cfg, s3, days)
    if records is None:
        return {"files": 0, "inserted": 0, "report": []}
    records = records.persist()
    report = _counts(records)
    src = (
        records.where(sf.col("reject_reason").isNull())
        .dropDuplicates(["asset", "minute_ts_us"])
        .withColumn("minute_ts", sf.expr("timestamp_micros(minute_ts_us)"))
        .select("asset", "minute_ts_us", "minute_ts", "price_usd", "source")
    )
    on = "t.asset = s.asset AND t.minute_ts_us = s.minute_ts_us AND " + day_predicate(
        "t.minute_ts", days
    )
    inserted = merge_into(spark, f"{catalog}.silver.minute_price", src, on)
    records.unpersist()
    return {"files": n_files, "inserted": inserted, "report": report}


def trade_records_df(spark, cfg: dict, s3, days: list[str], symbols: list[str], prices: dict):
    """(OUT_FIELDS + dt records of Bronze trades files + Kafka archive of those days, files, live_days)."""
    from pyspark.sql import functions as sf

    ingest_ts_us = now_us()
    prices = spark.sparkContext.broadcast(prices)
    schema = spark_schema(silver.OUT_FIELDS)

    def parse_files(batches):
        for pdf in batches:
            for path, content in zip(pdf["path"], pdf["content"], strict=True):
                _, native, day = silver.parse_bronze_key(path)
                recs = silver.trade_records(
                    bytes(content), native, ingest_ts_us=ingest_ts_us, prices=prices.value
                )
                yield from to_frames(recs, silver.OUT_FIELDS, day)

    def parse_live(batches):
        for pdf in batches:
            for day, lines in pdf.groupby("dt", sort=False)["value"]:
                recs = (silver.live_trade_record(line, prices=prices.value) for line in lines)
                yield from to_frames(recs, silver.OUT_FIELDS, day)

    parts, files = [], _bronze_files(cfg, s3, "trades", days, symbols)
    if files:
        raw = spark.read.format("binaryFile").load(files).select("path", "content")
        parts.append(raw.mapInPandas(parse_files, schema))
    live_days = _live_days(cfg, s3, days)
    for day in live_days:
        path = bronze_uri(cfg, "kafka", LIVE_TOPIC, f"dt={day}", "hour=*", "*.jsonl.gz")
        live = spark.read.text(path).withColumn("dt", sf.lit(day)).select("value", "dt")
        if symbols:
            live = live.where(sf.get_json_object("value", "$.native_symbol").isin(symbols))
        parts.append(live.mapInPandas(parse_live, schema))
    if not parts:
        return None, files, live_days
    records = parts[0]
    for part in parts[1:]:
        records = records.unionByName(part)
    return records, files, live_days


def load_trades(spark, cfg: dict, s3, days: list[str], symbols: list[str]) -> dict:
    from pyspark.sql import functions as sf

    catalog = cfg["iceberg"]["catalog_name"]
    prices = minute_prices(spark, catalog, days)
    records, files, live_days = trade_records_df(spark, cfg, s3, days, symbols, prices)
    if records is None:
        return {"files": 0, "live_days": [], "inserted": 0, "report": [], "audit_failures": []}
    records = records.persist()
    report = _counts(records)
    deduped = records.where(sf.col("reject_reason").isNull()).dropDuplicates(["event_id"]).persist()
    unique = deduped.count()
    src = deduped.withColumn("event_ts", sf.expr("timestamp_micros(event_ts_us)")).select(
        *silver.TRADE_FIELDS[:-1], "event_ts", "source"
    )
    on = "t.event_id = s.event_id AND " + day_predicate("t.event_ts", days)
    table, branch = f"{catalog}.silver.trades", audit_branch(days, symbols)
    start_branch(spark, table, branch)
    inserted = merge_into(spark, table, src, on, when_matched=FILL_USD, branch=branch)
    metrics = audit.merge_metrics(report, audit_silver(spark, table, branch, days))
    failed = audit.failures(metrics, cfg["quality_gate"])
    if not failed:
        inserted = publish_branch(spark, table, branch, src, on, when_matched=FILL_USD)
    records.unpersist()
    deduped.unpersist()
    return {
        "audit": metrics,
        "audit_failures": failed,
        "audit_branch": branch if failed else None,
        "files": len(files),
        "live_days": live_days,
        "inserted": inserted,
        "duplicates_in_batch": sum(r["records_valid"] for r in report) - unique,
        "already_in_silver": unique - inserted,
        "report": report,
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Bronze → silver.minute_price + silver.trades")
    parser.add_argument("--date", action="append", required=True, help="YYYY-MM-DD (repeatable)")
    parser.add_argument("--symbol", action="append", default=[], help="native symbol (repeatable)")
    args = parser.parse_args(argv)
    days = sorted({date.fromisoformat(d).isoformat() for d in args.date})

    started = time.monotonic()
    cfg = load_config()
    s3 = s3_client(cfg)
    spark = get_spark("cg-bronze-to-silver-trades", cfg)
    prices = load_minute_prices(spark, cfg, s3, days)
    log_kv(log, logging.INFO, "minute prices merged", job="minute_price", days=days, **prices)
    trades = load_trades(spark, cfg, s3, days, args.symbol)
    rejected = sum(sum(r["rejected"].values()) for r in trades["report"])
    log_kv(
        log,
        logging.WARNING if rejected or trades["audit_failures"] else logging.INFO,
        "silver trades NOT published" if trades["audit_failures"] else "silver trades merged",
        job="bronze_to_silver_trades",
        days=days,
        symbols=args.symbol,
        rows_in=sum(r["records_in"] for r in trades["report"]),
        rows_out=trades["inserted"],
        rows_rejected=rejected,
        duration_s=round(time.monotonic() - started, 1),
        **trades,
    )
    spark.stop()
    if not trades["files"] and not trades["live_days"]:
        log_kv(log, logging.WARNING, "no trade files in Bronze for these days", days=days)
    if trades["audit_failures"]:
        raise SystemExit(f"audit failed, nothing published: {trades['audit_failures']}")


if __name__ == "__main__":
    main()
