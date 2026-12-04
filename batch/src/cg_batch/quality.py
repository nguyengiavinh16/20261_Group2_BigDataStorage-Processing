"""gold.data_quality_daily (O7) definitions (BAT-14): one row per (dt, source). Pure; the Spark job aggregates.

Sources and what each column means (batch/README.md "Data quality", shared with R2/R5):
| source | records_in | gaps | late_events / p95_ingest_lag_ms |
|---|---|---|---|
| binance_vision | CSV rows of Bronze trades zips | missing Binance trade ids (ids are consecutive per symbol) | null (history files) |
| binance_vision_klines_1m | CSV rows of Bronze klines zips | missing minutes per asset (1440/day) | null |
| live | lines of the Kafka archive canonical.trades.v1 | missing Binance trade ids | ingest − event > allowed_lateness; p95 of ingest − event |
| aws_eth | rows of the Bronze tracked-token Parquet | null (no sequence to check) | null |
- records_valid = records that passed parsing/schema; duplicates = valid − distinct event ids (or keys).
- schema_errors / unknown_symbols = rejects by reason (SCHEMA_REASONS / UNKNOWN_REASONS).
- dlq_count = records the stream sent to dlq.* topics that day (archived in Bronze by R2), per source.
"""

from collections.abc import Iterable, Mapping

SCHEMA_REASONS = (
    "PARSE_ERROR",
    "SCHEMA_ERROR",
    "NOT_USD_QUOTED",
    "BAD_ADDRESS",
    "BAD_TX",
    "BAD_VALUE",
)
UNKNOWN_REASONS = ("UNKNOWN_SYMBOL", "UNTRACKED_TOKEN")
DQ_FIELDS = (
    "dt",
    "source",
    "records_in",
    "records_valid",
    "duplicates",
    "schema_errors",
    "unknown_symbols",
    "gaps",
    "late_events",
    "dlq_count",
    "p95_ingest_lag_ms",
    "computed_at_ts_us",
)
DLQ_TOPICS = {"dlq.normalizer.v1": "live", "dlq.detector.v1": "detector"}
MINUTES_PER_DAY = 1440


def run_days(dates: list[str] | None, dataset_extras: Iterable[Mapping], ds: str) -> list[str]:
    """Days of one data_quality_daily run: asked for > published by the triggering updates > the run date."""
    published = {d for extra in dataset_extras for d in (extra or {}).get("dates", ())}
    return sorted(set(dates or published or {ds}))


def reason_category(reason: str | None) -> str:
    if reason is None:
        return "valid"
    if reason in UNKNOWN_REASONS:
        return "unknown_symbols"
    if reason in SCHEMA_REASONS:
        return "schema_errors"
    return "other"


def sequence_gaps(ids: Iterable[int]) -> int:
    """Missing integers between consecutive sorted ids (duplicates ignored). Spark: lag() over a window."""
    gaps, prev = 0, None
    for i in sorted(set(ids)):
        if prev is not None:
            gaps += i - prev - 1
        prev = i
    return gaps


def minute_gaps(minutes: Iterable[int], expected: int = MINUTES_PER_DAY) -> int:
    return max(0, expected - len(set(minutes)))


def dq_row(
    dt: str,
    source: str,
    *,
    records_in: int,
    records_valid: int,
    distinct_valid: int,
    schema_errors: int = 0,
    unknown_symbols: int = 0,
    gaps: int | None = None,
    late_events: int | None = None,
    dlq_count: int = 0,
    p95_ingest_lag_ms: float | None = None,
    computed_at_ts_us: int,
) -> dict:
    return {
        "dt": dt,
        "source": source,
        "records_in": records_in,
        "records_valid": records_valid,
        "duplicates": records_valid - distinct_valid,
        "schema_errors": schema_errors,
        "unknown_symbols": unknown_symbols,
        "gaps": gaps,
        "late_events": late_events,
        "dlq_count": dlq_count,
        "p95_ingest_lag_ms": p95_ingest_lag_ms,
        "computed_at_ts_us": computed_at_ts_us,
    }


def add_dlq(rows: list[dict], dlq: Iterable[Mapping], *, computed_at_ts_us: int) -> list[dict]:
    """Attach DLQ counts {dt, topic, n} to the row of their source (a row with 0 records if none)."""
    by_key = {(r["dt"], r["source"]): r for r in rows}
    for d in dlq:
        source = DLQ_TOPICS.get(d["topic"], d["topic"])
        row = by_key.get((d["dt"], source))
        if row is None:
            row = dq_row(
                d["dt"],
                source,
                records_in=0,
                records_valid=0,
                distinct_valid=0,
                computed_at_ts_us=computed_at_ts_us,
            )
            by_key[(d["dt"], source)] = row
        row["dlq_count"] += int(d["n"])
    return [by_key[k] for k in sorted(by_key)]
