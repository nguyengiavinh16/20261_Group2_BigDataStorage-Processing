"""Prometheus metrics for the real-time detector (O8)."""

from __future__ import annotations

from cryptoguard_common.metrics import Counter, Histogram

TRADES_TOTAL = Counter("cg_detector_trades_total", "Canonical trades processed by detector")
LATE_EVENTS_TOTAL = Counter("cg_detector_late_events_total", "Late trades dropped after watermark")
WINDOWS_TOTAL = Counter("cg_detector_windows_total", "Closed feature windows emitted", ["window"])
ALERTS_TOTAL = Counter("cg_detector_alerts_total", "Alerts emitted by detector", ["type"])
EVENT_TO_ALERT_MS = Histogram(
    "cg_detector_latency_ms",
    "Detector latency from window_end to detected_at (ms)",
    buckets=(10.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 15000.0, 60000.0),
)
