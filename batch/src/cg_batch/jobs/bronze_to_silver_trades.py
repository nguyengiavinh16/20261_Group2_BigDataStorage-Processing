"""Bronze -> cg.silver.trades (BAT-04).

    spark-submit ... -m cg_batch.jobs.bronze_to_silver_trades --date 2026-11-01 [--symbol BTCUSDT]

Reads:
- bronze/binance_vision/spot/trades/<SYMBOL>/<date>.zip (headerless CSV)
- optional bronze/kafka/canonical.trades.v1/dt=<date>/ (.jsonl or .jsonl.gz)
Normalizes via cryptoguard_common.binance_vision.trade_row_to_canonical, deduplicates by event_id,
and executes an idempotent MERGE INTO cg.silver.trades.
"""

from __future__ import annotations

import argparse
import gzip
import json
import re
import time
from typing import Any

from cg_batch.bronze_store import BronzeStore, validate_date_str
from cg_batch.ingest.binance_vision import parse_binance_trades_zip
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import is_valid
from cryptoguard_common.log import get_logger, log_kv

log = get_logger("cg_batch.jobs.bronze_to_silver_trades")

_SYM_PATH_RE = re.compile(r"/trades/([A-Za-z0-9_-]+)/\d{4}-\d{2}-\d{2}\.zip$")


def extract_symbol_from_bronze_key(key: str) -> str:
    m = _SYM_PATH_RE.search(key)
    if m:
        return m.group(1).upper()
    fname = key.rsplit("/", 1)[-1]
    return fname.split("-trades-", 1)[0].upper()


def parse_kafka_canonical_jsonl(content: bytes) -> tuple[list[dict[str, Any]], int]:
    """Parse .jsonl or .jsonl.gz archive of canonical.trades.v1 records. Returns (valid_rows, rejected_count)."""
    if content[:2] == b"\x1f\x8b":
        content = gzip.decompress(content)
    rows: list[dict[str, Any]] = []
    rejected = 0
    for line in content.decode("utf-8", errors="replace").splitlines():
        text = line.strip()
        if not text:
            continue
        try:
            obj = json.loads(text)
        except json.JSONDecodeError:
            rejected += 1
            continue
        if not isinstance(obj, dict) or not is_valid(obj, "canonical_trade.v1"):
            rejected += 1
            continue
        rows.append({**obj, "source": "live"})
    return rows, rejected


def run_bronze_to_silver_trades(
    date_str: str,
    *,
    symbols: list[str] | None = None,
    local_dir: str | None = None,
    include_kafka_sink: bool = True,
    cfg: dict | None = None,
) -> dict[str, Any]:
    from pyspark.sql import functions as F  # noqa: N812
    from pyspark.sql.window import Window

    t0 = time.monotonic()
    c = cfg or load_config()
    d = validate_date_str(date_str)
    store = BronzeStore(c, local_dir=local_dir)
    spark = get_spark(f"cg-silver-trades-{d}", c)

    bv_prefix = f"{store.bronze_prefix}/binance_vision/spot/trades/"
    target_syms = {s.strip().upper() for s in symbols} if symbols else None
    zip_keys = [
        k
        for k in store.list_keys(bv_prefix)
        if k.endswith(f"/{d}.zip")
        and (target_syms is None or extract_symbol_from_bronze_key(k) in target_syms)
    ]

    all_rows: list[dict[str, Any]] = []
    rejected = 0
    for key in zip_keys:
        sym = extract_symbol_from_bronze_key(key)
        for rec in parse_binance_trades_zip(store.get_bytes(key), sym):
            if is_valid(rec, "canonical_trade.v1"):
                all_rows.append({**rec, "source": "binance_vision"})
            else:
                rejected += 1

    if include_kafka_sink:
        k_prefix = f"{store.bronze_prefix}/kafka/canonical.trades.v1/dt={d}/"
        for key in store.list_keys(k_prefix):
            if key.endswith(".jsonl") or key.endswith(".jsonl.gz"):
                k_rows, k_rej = parse_kafka_canonical_jsonl(store.get_bytes(key))
                all_rows.extend(k_rows)
                rejected += k_rej

    rows_in = len(all_rows) + rejected
    if not all_rows:
        summary = {
            "job": "bronze_to_silver_trades",
            "date": d,
            "rows_in": rows_in,
            "rows_out": 0,
            "duplicates": 0,
            "rows_rejected": rejected,
            "duration_s": round(time.monotonic() - t0, 3),
        }
        log_kv(log, 20, "bronze_to_silver_trades empty", **summary)
        return summary

    df = spark.createDataFrame(all_rows)
    df = df.withColumn("event_ts", F.timestamp_micros(F.col("event_ts_us")))
    win = Window.partitionBy("event_id").orderBy(F.col("ingest_ts_us").desc())
    dedup_df = df.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")
    rows_out = dedup_df.count()
    duplicates = len(all_rows) - rows_out

    dedup_df.createOrReplaceTempView("_stg_silver_trades")
    spark.sql(
        """
        MERGE INTO cg.silver.trades AS t
        USING _stg_silver_trades AS s
        ON t.event_id = s.event_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    summary = {
        "job": "bronze_to_silver_trades",
        "date": d,
        "rows_in": rows_in,
        "rows_out": int(rows_out),
        "duplicates": int(duplicates),
        "rows_rejected": rejected,
        "duration_s": round(time.monotonic() - t0, 3),
    }
    log_kv(log, 20, "bronze_to_silver_trades complete", **summary)
    return summary


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Bronze -> cg.silver.trades")
    parser.add_argument("--date", required=True)
    parser.add_argument("--symbol", action="append", default=None)
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--no-kafka-sink", action="store_true")
    args = parser.parse_args(argv)
    run_bronze_to_silver_trades(
        args.date,
        symbols=args.symbol,
        local_dir=args.local_dir,
        include_kafka_sink=not args.no_kafka_sink,
    )


if __name__ == "__main__":
    main()
