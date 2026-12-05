"""Daily Data Quality report aggregator (O7) -> cg.gold.dq_daily + MongoDB dq_reports."""

from __future__ import annotations

import argparse
import math
from collections.abc import Iterable
from typing import Any

from cg_batch.s3 import validate_date_str


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(pct / 100.0 * len(ordered)) - 1))
    return float(ordered[idx])


def compute_dq_metrics(
    source: str,
    date_str: str,
    total_records: int,
    duplicate_records: int = 0,
    schema_errors: int = 0,
    gaps: int = 0,
    lags_ms: Iterable[float] = (),
    dlq_count: int = 0,
) -> dict[str, Any]:
    denom = max(1, int(total_records) + int(schema_errors))
    return {
        "source": str(source).strip().lower(),
        "date": validate_date_str(date_str),
        "records": int(total_records),
        "dup_pct": round(100.0 * max(0, int(duplicate_records)) / denom, 4),
        "schema_error_pct": round(100.0 * max(0, int(schema_errors)) / denom, 4),
        "gaps": int(gaps),
        "p95_lag_ms": round(_percentile([float(x) for x in lags_ms if x >= 0], 95.0), 2),
        "dlq_count": int(dlq_count),
    }


def upsert_dq_reports_to_mongo(reports: list[dict[str, Any]], db: Any) -> int:
    for doc in reports:
        db["dq_reports"].update_one({"source": doc["source"], "date": doc["date"]}, {"$set": doc}, upsert=True)
    return len(reports)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.parse_args()
