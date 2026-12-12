"""cg.silver.labels + cg.silver.trades -> cg.gold.pump_cases (BAT-06)."""

from __future__ import annotations

import argparse
import json
import time
from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Any

from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.timeutil import US_PER_SECOND, UTC

log = get_logger("cg_batch.jobs.gold_pump_cases")

_PUMP_LABELS = frozenset({"pump", "pump_confirmed", "pump_suspected"})


def _parse_metadata(row: Mapping[str, Any]) -> dict[str, Any]:
    raw_meta = row.get("metadata")
    if isinstance(raw_meta, Mapping):
        return dict(raw_meta)
    raw_json = row.get("metadata_json")
    if isinstance(raw_json, str) and raw_json.strip():
        try:
            parsed = json.loads(raw_json)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass
    return {}


def build_pump_cases(
    label_rows: Iterable[Mapping[str, Any]],
    available_trade_dates: Mapping[str, set[str]],
    *,
    default_exchange: str = "binance",
) -> list[dict[str, Any]]:
    """Build cg.gold.pump_cases rows and flag whether Silver trades cover each pump UTC date."""
    cases: dict[str, dict[str, Any]] = {}
    for row in label_rows:
        etype = str(row.get("entity_type") or "")
        lbl = str(row.get("label") or "").lower()
        if etype not in ("pump_event", "symbol") or lbl not in _PUMP_LABELS:
            continue

        entity_id = str(row.get("entity_id") or "")
        meta = _parse_metadata(row)
        parts = entity_id.split(":")
        symbol = parts[0] if parts else entity_id
        exchange = str(
            meta.get("exchange") or (parts[1] if len(parts) >= 2 and parts[1] else default_exchange)
        ).lower()
        announce_ts_us = int(row["valid_from_ts_us"])
        pump_id = str(meta.get("pump_id") or row.get("label_id") or entity_id)
        date_str = datetime.fromtimestamp(announce_ts_us // US_PER_SECOND, tz=UTC).strftime(
            "%Y-%m-%d"
        )
        has_data = date_str in available_trade_dates.get(symbol, set())
        group = str(meta.get("group") or row.get("source") or "pump_dataset")
        cases[pump_id] = {
            "pump_id": pump_id,
            "symbol": symbol,
            "exchange": exchange,
            "announce_ts_us": announce_ts_us,
            "source": str(row.get("source") or "pump_dataset"),
            "has_trade_data": bool(has_data),
            "notes": f"group={group};date={date_str}",
        }

    return sorted(cases.values(), key=lambda c: (c["announce_ts_us"], c["pump_id"]))


def run_gold_pump_cases(*, cfg: dict | None = None) -> dict[str, Any]:
    t0 = time.monotonic()
    c = cfg or load_config()
    spark = get_spark("cg-gold-pump-cases", c)

    label_df = spark.sql(
        """
        SELECT label_id, entity_type, entity_id, label, source, confidence,
               valid_from_ts_us, valid_to_ts_us, metadata_json
        FROM cg.silver.labels
        WHERE entity_type IN ('pump_event', 'symbol')
        """
    )
    label_rows = [r.asDict() for r in label_df.collect()]

    dates_df = spark.sql(
        """
        SELECT DISTINCT symbol, CAST(to_date(event_ts) AS STRING) AS dt
        FROM cg.silver.trades
        """
    )
    available: dict[str, set[str]] = {}
    for r in dates_df.collect():
        available.setdefault(str(r["symbol"]), set()).add(str(r["dt"]))

    cases = build_pump_cases(label_rows, available)
    if cases:
        cdf = spark.createDataFrame(cases)
        cdf.createOrReplaceTempView("_stg_gold_pump_cases")
        spark.sql(
            """
            MERGE INTO cg.gold.pump_cases AS t
            USING _stg_gold_pump_cases AS s
            ON t.pump_id = s.pump_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    summary = {
        "job": "gold_pump_cases",
        "rows_in": len(label_rows),
        "rows_out": len(cases),
        "with_trade_data": sum(1 for item in cases if item["has_trade_data"]),
        "duration_s": round(time.monotonic() - t0, 3),
    }
    log_kv(log, 20, "gold_pump_cases complete", **summary)
    return summary


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build cg.gold.pump_cases from silver.labels")
    parser.parse_args(argv)
    run_gold_pump_cases()


if __name__ == "__main__":
    main()
