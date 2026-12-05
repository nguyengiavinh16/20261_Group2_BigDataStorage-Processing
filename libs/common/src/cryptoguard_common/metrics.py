"""Prometheus metrics helpers with safe no-op fallback when prometheus_client is absent."""

from __future__ import annotations

import logging
import os
from typing import Any

log = logging.getLogger(__name__)
_started = False

try:
    from prometheus_client import Counter, Gauge, Histogram, start_http_server  # type: ignore[import-untyped]
except ImportError:  # pragma: no cover - optional in minimal test envs
    class _NoopMetric:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def labels(self, *args: Any, **kwargs: Any) -> _NoopMetric:
            return self

        def inc(self, amount: float = 1.0) -> None:
            pass

        def dec(self, amount: float = 1.0) -> None:
            pass

        def set(self, value: float) -> None:
            pass

        def observe(self, amount: float) -> None:
            pass

    Counter = Gauge = Histogram = _NoopMetric  # type: ignore[misc,assignment]

    def start_http_server(*args: Any, **kwargs: Any) -> None:
        return None


__all__ = ["Counter", "Gauge", "Histogram", "start_metrics_server"]


def start_metrics_server(port: int | None = None) -> None:
    """Start Prometheus HTTP server once on the requested port (default 9100 or METRICS_PORT)."""
    global _started
    if _started:
        return
    p = port or int(os.environ.get("METRICS_PORT", "9100"))
    try:
        start_http_server(p)
        _started = True
        log.info("Prometheus metrics server listening at http://0.0.0.0:%d/metrics", p)
    except OSError as exc:
        log.warning("Could not bind metrics port %d: %s", p, exc)
