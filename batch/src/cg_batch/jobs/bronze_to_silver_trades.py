"""Bronze → cg.silver.trades (BAT-04).

Dedup on (exchange, symbol, trade_id) / event_id; idempotent per-date Iceberg MERGE/overwrite.
"""

from __future__ import annotations

import argparse
import json
import re
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import Any

from cg_batch.ingest.binance_vision import parse_binance_trades_zip
from cg_batch.s3 import BronzeStore, validate_date_str
from cg_batch.spark_session import bronze_uri, get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import now_us

log = get_logger("cg_batch.jobs.bronze_to_silver_trades")
_SYM_PATH_RE = re.compile(r"symbol=([A-Za-z0-9_-]+)/")


def _extract_symbol_from_path(path_str: str) -> str:
    m = _SYM_PATH_RE.search(path_str)
    if m:
        return m.group(1).upper()
    return path_str.rsplit("/", 1)[-1].split("-trades-", 1)[0].upper()


def parse_kafka_canonical_jsonl(content: bytes, target_date_str: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for line in content.decode("utf-8", errors="replace").splitlines():
        text = line.strip()
        if not text:
            continue
        try:
            obj = json.loads(text)
        except json.JSONDecodeError:
            continue
        ts_us = int(obj.get("event_ts_us") or 0)
        if not ts_us and obj.get("event_ts_ms") is not None:
            ts_us = int(obj["event_ts_ms"]) * 1_000
        rows.append(
            {
                "event_id": str(obj.get("event_id") or ""),
                "exchange": str(obj.get("exchange") or "binance").lower(),
                "symbol": str(obj.get("symbol") or "").upper(),
                "base": str(obj.get("base") or "").upper(),
                "quote": str(obj.get("quote") or "").upper(),
                "native_symbol": str(obj.get("native_symbol") or ""),
                "trade_id": str(obj.get("trade_id") or ""),
                "price": float(obj.get("price") or 0.0),
                "qty": float(obj.get("qty") or 0.0),
                "quote_qty": float(obj.get("quote_qty") or 0.0),
                "quote_qty_usd": float(obj["quote_qty_usd"]) if obj.get("quote_qty_usd") is not None else None,
                "taker_side": str(obj.get("taker_side") or "unknown").lower(),
                "event_ts_us": ts_us,
                "ingest_ts_us": int(obj.get("ingest_ts_us") or ts_us),
                "event_ts": datetime.fromtimestamp(ts_us / 1_000_000.0, tz=timezone.utc),
                "source": "live",
            }
        )
    return rows


def _unzip_rows(items: Iterable[Any], ingest_ts_us: int) -> Iterable[dict[str, Any]]:
    for item in items:
        sym = _extract_symbol_from_path(str(item.path))
        for rec in parse_binance_trades_zip(bytes(item.content), sym, ingest_ts_us=ingest_ts_us):
            rec["event_ts"] = datetime.fromtimestamp(rec["event_ts_us"] / 1_000_000.0, tz=timezone.utc)
            rec["source"] = "binance_vision"
            yield rec


def run_bronze_to_silver_trades(
    date_str: str,
    *,
    symbol: str | None = None,
    include_kafka_sink: bool = False,
) -> int:
    from pyspark.sql import Window, functions as F

    d = validate_date_str(date_str)
    cfg = load_config()
    spark = get_spark(f"cg-silver-trades-{d}", cfg)
    ingest_us = now_us()

    sym_glob = symbol.upper() if symbol else "*"
    zip_glob = bronze_uri(cfg, "binance_vision", "trades", f"symbol={sym_glob}", f"date={d}", "*.zip")
    dfs = []
    try:
        bin_df = spark.read.format("binaryFile").load(zip_glob)
        rdd = bin_df.select("path", "content").rdd.mapPartitions(lambda part: _unzip_rows(part, ingest_us))
        if not rdd.isEmpty():
            dfs.append(spark.createDataFrame(rdd))
    except Exception as exc:  # noqa: BLE001
        log.warning("no binance_vision zips at %s (%s)", zip_glob, exc)

    if include_kafka_sink:
        store = BronzeStore(cfg=cfg)
        kafka_rows: list[dict[str, Any]] = []
        for k in store.list_keys(f"kafka/canonical.trades.v1/date={d}/"):
            kafka_rows.extend(parse_kafka_canonical_jsonl(store.get_bytes(k), d))
        if kafka_rows:
            dfs.append(spark.createDataFrame(kafka_rows))

    if not dfs:
        return 0
    combined = dfs[0]
    for extra in dfs[1:]:
        combined = combined.unionByName(extra, allowMissingColumns=True)

    win = Window.partitionBy("exchange", "symbol", "trade_id").orderBy(F.col("ingest_ts_us").asc())
    deduped = combined.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")
    deduped.createOrReplaceTempView("_silver_trades_stage")
    spark.sql(
        """
        MERGE INTO cg.silver.trades t
        USING _silver_trades_stage s
        ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    return int(deduped.count())


def main() -> None:
    parser = argparse.ArgumentParser(description="Bronze -> cg.silver.trades (BAT-04)")
    parser.add_argument("--date", required=True)
    parser.add_argument("--symbol", default=None)
    parser.add_argument("--include-kafka-sink", action="store_true")
    args = parser.parse_args()
    cnt = run_bronze_to_silver_trades(
        args.date, symbol=args.symbol, include_kafka_sink=args.include_kafka_sink
    )
    log.info("merged %d silver.trades rows", cnt)


if __name__ == "__main__":
    main()
