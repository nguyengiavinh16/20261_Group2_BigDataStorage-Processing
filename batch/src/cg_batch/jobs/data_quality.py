"""Bronze DLQ + Silver counts/lags -> cg.gold.data_quality_daily (Output O7, BAT-14)."""

from __future__ import annotations

import argparse
import gzip
import json
import math
import time
from collections import defaultdict
from collections.abc import Iterable, Mapping
from typing import Any

from cg_batch.bronze_store import BronzeStore, validate_date_str
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import is_valid
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.timeutil import now_us

log = get_logger("cg_batch.jobs.data_quality")


def parse_archived_dlq(content: bytes) -> list[dict[str, Any]]:
    """Parse .jsonl or .jsonl.gz archive of DlqRecord v1 messages."""
    if content[:2] == b"\x1f\x8b":
        content = gzip.decompress(content)
    records: list[dict[str, Any]] = []
    for line in content.decode("utf-8", errors="replace").splitlines():
        text = line.strip()
        if not text:
            continue
        try:
            obj = json.loads(text)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict) and is_valid(obj, "dlq_record.v1"):
            records.append(obj)
    return records


def _source_from_dlq(rec: Mapping[str, Any]) -> str:
    topic = str(rec.get("source_topic") or "").lower()
    if "eth" in topic:
        return "eth"
    parts = topic.split(".")
    if len(parts) >= 4 and parts[0] == "raw" and parts[1] == "trades":
        return parts[2]
    try:
        raw_obj = json.loads(str(rec.get("raw_value") or ""))
        if isinstance(raw_obj, dict) and raw_obj.get("source"):
            return str(raw_obj["source"]).lower()
    except (json.JSONDecodeError, TypeError):
        pass
    return str(rec.get("detected_by") or "unknown").lower()


def _percentile_95(values: list[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    idx = math.ceil(0.95 * len(ordered)) - 1
    idx = max(0, min(len(ordered) - 1, idx))
    return round(ordered[idx], 3)


def aggregate_data_quality_daily(
    date_str: str,
    *,
    dlq_records: Iterable[Mapping[str, Any]],
    trade_records: Iterable[Mapping[str, Any]] = (),
    onchain_records: Iterable[Mapping[str, Any]] = (),
    computed_at_ts_us: int | None = None,
) -> list[dict[str, Any]]:
    """Compute one cg.gold.data_quality_daily row per source for date_str."""
    d = validate_date_str(date_str)
    comp_ts = computed_at_ts_us if computed_at_ts_us is not None else now_us()

    stats: dict[str, dict[str, Any]] = defaultdict(
        lambda: {
            "records_valid": 0,
            "duplicates": 0,
            "schema_errors": 0,
            "unknown_symbols": 0,
            "gaps": 0,
            "late_events": 0,
            "dlq_count": 0,
            "lags_ms": [],
        }
    )

    for tr in trade_records:
        src = str(tr.get("exchange") or "unknown").lower()
        st = stats[src]
        st["records_valid"] += 1
        ing = tr.get("ingest_ts_us")
        evt = tr.get("event_ts_us")
        if ing is not None and evt is not None:
            st["lags_ms"].append(max(0.0, (int(ing) - int(evt)) / 1000.0))

    for on in onchain_records:
        st = stats["eth"]
        st["records_valid"] += 1
        ing = on.get("ingest_ts_us")
        blk = on.get("block_ts_us")
        if ing is not None and blk is not None:
            st["lags_ms"].append(max(0.0, (int(ing) - int(blk)) / 1000.0))

    for rec in dlq_records:
        src = _source_from_dlq(rec)
        st = stats[src]
        st["dlq_count"] += 1
        err = str(rec.get("error_type") or "").upper()
        if err in ("SCHEMA_VIOLATION", "SCHEMA_ERROR", "PARSE_ERROR", "INVALID_VALUE", "VALUE_ERROR"):
            st["schema_errors"] += 1
        elif err == "UNKNOWN_SYMBOL":
            st["unknown_symbols"] += 1
        elif err == "DUPLICATE":
            st["duplicates"] += 1
        elif err == "GAP":
            st["gaps"] += 1
        elif err == "LATE_EVENT":
            st["late_events"] += 1

    rows: list[dict[str, Any]] = []
    for src in sorted(stats):
        st = stats[src]
        records_valid = int(st["records_valid"])
        dlq_count = int(st["dlq_count"])
        rows.append(
            {
                "dt": d,
                "source": src,
                "records_in": records_valid + dlq_count + int(st["duplicates"]),
                "records_valid": records_valid,
                "duplicates": int(st["duplicates"]),
                "schema_errors": int(st["schema_errors"]),
                "unknown_symbols": int(st["unknown_symbols"]),
                "gaps": int(st["gaps"]),
                "late_events": int(st["late_events"]),
                "dlq_count": dlq_count,
                "p95_ingest_lag_ms": _percentile_95(st["lags_ms"]),
                "computed_at_ts_us": int(comp_ts),
            }
        )
    return rows


def run_data_quality_daily(
    date_str: str,
    *,
    local_dir: str | None = None,
    cfg: dict | None = None,
) -> dict[str, Any]:
    from pyspark.sql import functions as F  # noqa: N812

    t0 = time.monotonic()
    c = cfg or load_config()
    d = validate_date_str(date_str)
    store = BronzeStore(c, local_dir=local_dir)
    spark = get_spark(f"cg-gold-data-quality-{d}", c)

    dlq_records: list[dict[str, Any]] = []
    for dlq_topic in ("dlq.normalizer.v1", "dlq.detector.v1"):
        prefix = f"{store.bronze_prefix}/kafka/{dlq_topic}/dt={d}/"
        for key in store.list_keys(prefix):
            if key.endswith(".jsonl") or key.endswith(".jsonl.gz"):
                dlq_records.extend(parse_archived_dlq(store.get_bytes(key)))

    trades_df = spark.sql(
        f"""
        SELECT exchange, event_ts_us, ingest_ts_us
        FROM cg.silver.trades
        WHERE to_date(event_ts) = DATE '{d}'
        """
    )
    trade_rows = [r.asDict() for r in trades_df.collect()]

    onchain_df = spark.sql(
        f"""
        SELECT block_ts_us
        FROM cg.silver.onchain_transfers
        WHERE to_date(block_ts) = DATE '{d}'
        """
    )
    onchain_rows = [r.asDict() for r in onchain_df.collect()]

    dq_rows = aggregate_data_quality_daily(
        d,
        dlq_records=dlq_records,
        trade_records=trade_rows,
        onchain_records=onchain_rows,
    )
    if dq_rows:
        df = spark.createDataFrame(dq_rows).withColumn("dt", F.to_date(F.col("dt")))
        df.createOrReplaceTempView("_stg_gold_data_quality_daily")
        spark.sql(
            """
            MERGE INTO cg.gold.data_quality_daily AS t
            USING _stg_gold_data_quality_daily AS s
            ON t.dt = s.dt AND t.source = s.source
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    summary = {
        "job": "data_quality",
        "date": d,
        "dlq_in": len(dlq_records),
        "trades_in": len(trade_rows),
        "onchain_in": len(onchain_rows),
        "sources_out": len(dq_rows),
        "duration_s": round(time.monotonic() - t0, 3),
    }
    log_kv(log, 20, "data_quality complete", **summary)
    return summary


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build cg.gold.data_quality_daily (O7)")
    parser.add_argument("--date", required=True, help="UTC date YYYY-MM-DD")
    parser.add_argument("--local-dir", default=None)
    args = parser.parse_args(argv)
    run_data_quality_daily(args.date, local_dir=args.local_dir)


if __name__ == "__main__":
    main()
