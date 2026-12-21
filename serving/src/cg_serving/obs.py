"""Prometheus metrics for the serving layer (names fixed in serving/README.md and team/05 §8)."""

from prometheus_client import Counter, Gauge, Histogram

API_REQUESTS = Counter("cg_api_requests", "API requests", ["route", "status"])
API_LATENCY_MS = Histogram(
    "cg_api_latency_ms",
    "API latency in milliseconds",
    ["route"],
    buckets=(5, 10, 25, 50, 100, 250, 500, 1000, 2500),
)
WS_CLIENTS = Gauge("cg_ws_clients", "Connected dashboard WebSocket clients")
SINK_MESSAGES = Counter(
    "cg_sink_messages", "Sink messages by topic and result", ["topic", "result"]
)
SINK_INVALID = Counter("cg_sink_invalid", "Sink messages rejected by validation", ["topic"])
