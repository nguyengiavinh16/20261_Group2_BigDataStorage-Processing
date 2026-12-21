"""Bounded Gold snapshots for Grafana. Dates/hours are event-time labels, never scrape time."""

from prometheus_client import CollectorRegistry, Gauge, generate_latest

from cg_serving.analytics import market_summary


def snapshot_metrics(repo) -> bytes:
    registry = CollectorRegistry()
    summary = market_summary(repo.market_rows({"window_seconds": 60}, 10000))
    latest = Gauge(
        "cg_market_volume_z",
        "Latest observed Gold volume_z",
        ["symbol", "exchange"],
        registry=registry,
    )
    for row in summary["top_symbols"]:
        if row["volume_z"] is not None:
            latest.labels(row["symbol"], row["exchange"]).set(row["volume_z"])
    hourly = Gauge(
        "cg_market_volume_z_hourly",
        "Mean observed Gold volume_z per UTC event hour",
        ["symbol", "exchange", "hour"],
        registry=registry,
    )
    for row in summary["volume_z_hourly"]:
        hourly.labels(row["symbol"], row["exchange"], row["hour"]).set(row["volume_z"])
    quality = Gauge(
        "cg_data_quality_records",
        "Gold daily quality counts by event date",
        ["source", "date", "result"],
        registry=registry,
    )
    for row in repo.quality({}, 1000):
        for field in ("records_in", "records_valid", "duplicates", "schema_errors", "dlq_count"):
            value = row.get(field)
            if value is not None:
                quality.labels(row["source"], row["dt"], field).set(value)
    return generate_latest(registry)
