"""Normalizer Prometheus metrics helpers for PyFlink operators (ING-09)."""

from __future__ import annotations

INGEST_LAG_BUCKETS_MS = (10, 50, 100, 250, 500, 1000, 2500, 5000, 15000)


class FlinkNormalizerMetrics:
    """Exposes all R2 normalizer metrics via Flink RuntimeContext.get_metrics_group()."""

    def __init__(self, metric_group) -> None:
        self._group = metric_group
        self._records: dict[str, object] = {}
        self._dlq: dict[str, object] = {}
        self._duplicates: dict[str, object] = {}
        self._gaps: dict[tuple[str, str], object] = {}
        self._lag_count = metric_group.counter("cg_normalizer_ingest_lag_ms_count")
        self._lag_sum = metric_group.counter("cg_normalizer_ingest_lag_ms_sum")
        self._lag_buckets = [
            (
                upper,
                metric_group.add_group("le", str(upper)).counter(
                    "cg_normalizer_ingest_lag_ms_bucket"
                ),
            )
            for upper in INGEST_LAG_BUCKETS_MS
        ]
        self._lag_inf = metric_group.add_group("le", "+Inf").counter(
            "cg_normalizer_ingest_lag_ms_bucket"
        )

    def inc_records(self, exchange: str, count: int = 1) -> None:
        counter = self._records.get(exchange)
        if counter is None:
            counter = self._group.add_group("exchange", exchange).counter(
                "cg_normalizer_records_total"
            )
            self._records[exchange] = counter
        counter.inc(count)

    def inc_dlq(self, error_type: str, count: int = 1) -> None:
        counter = self._dlq.get(error_type)
        if counter is None:
            counter = self._group.add_group("error_type", error_type).counter(
                "cg_normalizer_dlq_total"
            )
            self._dlq[error_type] = counter
        counter.inc(count)

    def inc_duplicate(self, exchange: str, count: int = 1) -> None:
        counter = self._duplicates.get(exchange)
        if counter is None:
            counter = self._group.add_group("exchange", exchange).counter(
                "cg_normalizer_duplicates_total"
            )
            self._duplicates[exchange] = counter
        counter.inc(count)

    def inc_gap(self, exchange: str, count: int = 1, kind: str = "trade_id") -> None:
        if count <= 0:
            return
        cache_key = (exchange, kind)
        counter = self._gaps.get(cache_key)
        if counter is None:
            counter = (
                self._group.add_group("exchange", exchange)
                .add_group("kind", kind)
                .counter("cg_normalizer_gaps_total")
            )
            self._gaps[cache_key] = counter
        counter.inc(count)

    def observe_ingest_lag_ms(self, lag_ms: int) -> None:
        clamped = max(0, int(lag_ms))
        self._lag_count.inc()
        self._lag_sum.inc(clamped)
        self._lag_inf.inc()
        for upper, counter in self._lag_buckets:
            if clamped <= upper:
                counter.inc()
