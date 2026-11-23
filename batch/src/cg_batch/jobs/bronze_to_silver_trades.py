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
4. One log line with counts per day and source (records_in, valid, rejected by reason, usd_missing) plus
   in-batch duplicates and rows inserted: the inputs of gold.data_quality_daily (BAT-14).
"""

import argparse
import logging
import time
from collections import defaultdict
from collections.abc import Iterable, Iterator
from datetime import date, timedelta

from cg_batch import silver
from cg_batch.spark_session import bronze_uri, get_spark
from cg_batch.storage import s3_client
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.timeutil import now_us

log = get_logger("cg_batch.jobs.bronze_to_silver_trades")

SPOT = "binance_vision/spot"
LIVE_TOPIC = "canonical.trades.v1"
CHUNK_ROWS = 50_000  # rows per pandas batch handed back to Spark (bounds Python worker memory)
TYPES = {
    "price": "double",
    "qty": "double",
    "quote_qty": "double",
    "quote_qty_usd": "double",
    "price_usd": "double",
    "event_ts_us": "bigint",
    "ingest_ts_us": "bigint",
    "minute_ts_us": "bigint",
}


def spark_schema(fields: Iterable[str]) -> str:
    """DDL schema of the mapInPandas output: the record fields + `dt` (day of the Bronze file/partition)."""
    return ", ".join(f"{f} {TYPES.get(f, 'string')}" for f in (*fields, "dt"))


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


def day_ranges(days: Iterable[str]) -> list[tuple[date, date]]:
    """Contiguous [start, end) ranges covering the given days."""
    ranges: list[list[date]] = []
    for d in sorted({date.fromisoformat(x) for x in days}):
        if ranges and ranges[-1][1] == d:
            ranges[-1][1] = d + timedelta(days=1)
        else:
            ranges.append([d, d + timedelta(days=1)])
    return [(a, b) for a, b in ranges]


def day_predicate(column: str, days: Iterable[str]) -> str:
    """SQL filter on a TIMESTAMP column for the given days; prunes Iceberg days() partitions in MERGE."""
    parts = [
        f"({column} >= TIMESTAMP '{a.isoformat()} 00:00:00' AND {column} < TIMESTAMP '{b.isoformat()} 00:00:00')"
        for a, b in day_ranges(days)
    ]
    if not parts:
        raise ValueError("no days")
    return "(" + " OR ".join(parts) + ")"


def to_frames(records: Iterable[dict], fields: tuple[str, ...], dt: str, size: int = CHUNK_ROWS):
    """Records → pandas DataFrames of ≤ size rows with Spark-compatible dtypes (nullable bigint)."""
    batch: list[dict] = []
    for rec in records:
        batch.append(rec)
        if len(batch) >= size:
            yield _frame(batch, fields, dt)
            batch = []
    if batch:
        yield _frame(batch, fields, dt)


def _frame(batch: list[dict], fields: tuple[str, ...], dt: str):
    import pandas as pd

    df = pd.DataFrame.from_records(batch, columns=list(fields))
    for col in fields:
        kind = TYPES.get(col)
        if kind == "bigint":
            df[col] = df[col].astype("Int64")
        elif kind == "double":
            df[col] = df[col].astype("float64")
    df["dt"] = dt
    return df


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


def _list_keys(s3, bucket: str, prefix: str) -> Iterator[str]:
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            yield obj["Key"]


def _bronze_files(cfg: dict, s3, dataset: str, days: list[str], symbols: list[str]) -> list[str]:
    st = cfg["storage"]
    base = f"{st['bronze_prefix']}/{SPOT}/{dataset}/"
    prefixes = [f"{base}{s}/" for s in symbols] if symbols else [base]
    keys = [k for p in prefixes for k in _list_keys(s3, st["bucket"], p)]
    return [f"s3a://{st['bucket']}/{k}" for k in select_keys(keys, days, symbols)]


def _live_days(cfg: dict, s3, days: list[str]) -> list[str]:
    st, name = cfg["storage"], topic(LIVE_TOPIC)["name"]
    return [
        d
        for d in days
        if next(_list_keys(s3, st["bucket"], f"{st['bronze_prefix']}/kafka/{name}/dt={d}/"), None)
    ]


def _total_records(spark, table: str) -> int:
    rows = spark.sql(
        f"SELECT summary['total-records'] AS n FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).collect()
    return int(rows[0]["n"]) if rows and rows[0]["n"] is not None else 0


def _merge(spark, table: str, src, on: str, *, fill_usd: bool) -> int:
    """MERGE `src` into `table`; returns the number of rows inserted (from snapshot summaries)."""
    view = f"cg_src_{table.replace('.', '_')}"
    src.createOrReplaceTempView(view)
    update = (
        "WHEN MATCHED AND t.quote_qty_usd IS NULL AND s.quote_qty_usd IS NOT NULL "
        "THEN UPDATE SET t.quote_qty_usd = s.quote_qty_usd "
        if fill_usd
        else ""
    )
    before = _total_records(spark, table)
    spark.sql(f"MERGE INTO {table} t USING {view} s ON {on} {update}WHEN NOT MATCHED THEN INSERT *")
    return _total_records(spark, table) - before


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


def load_minute_prices(spark, cfg: dict, s3, days: list[str]) -> dict:
    from pyspark.sql import functions as sf

    catalog = cfg["iceberg"]["catalog_name"]
    paths = _bronze_files(cfg, s3, "klines_1m", days, [])
    if not paths:
        return {"files": 0, "inserted": 0, "report": []}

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
        .persist()
    )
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
    inserted = _merge(spark, f"{catalog}.silver.minute_price", src, on, fill_usd=False)
    records.unpersist()
    return {"files": len(paths), "inserted": inserted, "report": report}


def _prices(spark, cfg: dict, days: list[str]) -> dict[tuple[str, int], float]:
    table = f"{cfg['iceberg']['catalog_name']}.silver.minute_price"
    rows = (
        spark.table(table)
        .where(day_predicate("minute_ts", days))
        .select("asset", "minute_ts_us", "price_usd")
        .collect()
    )
    return {(r["asset"], r["minute_ts_us"]): r["price_usd"] for r in rows}


def load_trades(spark, cfg: dict, s3, days: list[str], symbols: list[str]) -> dict:
    from pyspark.sql import functions as sf

    catalog = cfg["iceberg"]["catalog_name"]
    ingest_ts_us = now_us()
    prices = spark.sparkContext.broadcast(_prices(spark, cfg, days))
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
        return {"files": 0, "live_days": [], "inserted": 0, "report": []}

    records = parts[0]
    for part in parts[1:]:
        records = records.unionByName(part)
    records = records.persist()
    report = _counts(records)
    deduped = records.where(sf.col("reject_reason").isNull()).dropDuplicates(["event_id"]).persist()
    unique = deduped.count()
    src = deduped.withColumn("event_ts", sf.expr("timestamp_micros(event_ts_us)")).select(
        *silver.TRADE_FIELDS[:-1], "event_ts", "source"
    )
    on = "t.event_id = s.event_id AND " + day_predicate("t.event_ts", days)
    inserted = _merge(spark, f"{catalog}.silver.trades", src, on, fill_usd=True)
    records.unpersist()
    deduped.unpersist()
    return {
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
        logging.WARNING if rejected else logging.INFO,
        "silver trades merged",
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


if __name__ == "__main__":
    main()
