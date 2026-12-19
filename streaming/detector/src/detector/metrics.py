"""Detector latency buckets and structured diagnostic fields."""

import logging
from time import monotonic_ns

from cryptoguard_common.log import log_kv
from cryptoguard_common.timeutil import US_PER_SECOND

US_PER_MILLISECOND = US_PER_SECOND // 1000
LATENCY_BUCKETS_MS = (100, 250, 500, 1000, 2500, 5000, 7500, 10000, 15000, 30000, 60000, 120000)
REDIS_BUCKETS_US = (100, 250, 500, 1000, 2500, 5000, 10000, 25000, 50000, 100000, 250000, 500000)


def decision_outcome(feature: dict, triggered: bool) -> str:
    """Explain one decision. Dump can fire even with an unknown taker side."""
    if triggered:
        return "alert"
    if feature.get("volume_usd") is None:
        return "missing_usd"
    if feature.get("baseline_volume_usd") is None:
        return "missing_baseline"
    if (
        feature.get("volume_z") is None
        or feature.get("taker_buy_ratio") is None
        or not feature["is_complete"]
    ):
        return "missing_input"
    return "below_threshold"


class DecisionMetrics:
    def __init__(self, group):
        self.counters = {
            outcome: group.add_group("outcome", outcome).counter("cg_detector_decisions_total")
            for outcome in (
                "missing_usd",
                "missing_baseline",
                "missing_input",
                "below_threshold",
                "alert",
            )
        }

    def observe(self, feature: dict, triggered: bool) -> None:
        self.counters[decision_outcome(feature, triggered)].inc()


def live_alert_latency_ms(alert: dict) -> int | None:
    if alert.get("replay_run_id") is not None:
        return None
    return (alert["detected_at_ts_us"] - alert["window_end_ts_us"]) // US_PER_MILLISECOND


class LatencyHistogram:
    """Cumulative Prometheus buckets backed by PyFlink counters."""

    def __init__(self, group, name: str = "cg_detector_latency_ms", buckets=LATENCY_BUCKETS_MS):
        self.count = group.counter(f"{name}_count")
        self.sum = group.counter(f"{name}_sum")
        self.buckets = [
            (upper, group.add_group("le", str(upper)).counter(f"{name}_bucket"))
            for upper in buckets
        ]
        self.overflow = group.add_group("le", "+Inf").counter(f"{name}_bucket")

    def observe(self, latency: int) -> None:
        if latency < 0:
            return
        self.count.inc()
        self.sum.inc(latency)
        self.overflow.inc()
        for upper, counter in self.buckets:
            if latency <= upper:
                counter.inc()


class TimedRedisGet:
    """Measure only cache misses, including failed GETs and socket timeouts."""

    def __init__(self, get, group, *, clock=monotonic_ns):
        self.get = get
        self.clock = clock
        self.duration = LatencyHistogram(group, "cg_detector_redis_get_us", REDIS_BUCKETS_US)

    def __call__(self, key: str):
        start = self.clock()
        try:
            return self.get(key)
        finally:
            self.duration.observe((self.clock() - start) // 1000)


def log_rejection(logger, record: dict, replay_run_id: str | None = None) -> None:
    log_kv(
        logger,
        logging.WARNING,
        "trade_rejected",
        error_type=record["error_type"],
        detected_by=record["detected_by"],
        source_topic=record["source_topic"],
        source_partition=record["source_partition"],
        source_offset=record["source_offset"],
        replay_run_id=replay_run_id,
    )
