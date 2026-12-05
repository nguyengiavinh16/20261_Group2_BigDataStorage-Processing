"""Pure-Python Kafka normalizer runner (lightweight alternative to PyFlink on low-RAM laptops)."""

from __future__ import annotations

import argparse
import signal
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic as check_topic
from cryptoguard_common.kafka_io import dumps_json, is_real_error, make_consumer, make_producer, produce_json
from cryptoguard_common.log import get_logger
from cryptoguard_common.metrics import Counter, Histogram, start_metrics_server
from cryptoguard_common.timeutil import now_us
from normalizer.dedup import TtlDedupSet
from normalizer.gaps import TradeGapTracker
from normalizer.normalize import normalize_envelope

NORMALIZER_IN = Counter("cg_normalizer_in_total", "Raw messages received by normalizer", ["source"])
NORMALIZER_OUT = Counter("cg_normalizer_out_total", "Canonical trades emitted", ["source"])
NORMALIZER_DLQ = Counter("cg_normalizer_dlq_total", "Messages sent to DLQ", ["source", "reason"])
NORMALIZER_DUPLICATES = Counter(
    "cg_normalizer_duplicates_total", "Duplicate trades dropped by event_id", ["source"]
)
NORMALIZER_LAG_MS = Histogram(
    "cg_normalizer_lag_ms",
    "Normalizer processing lag (ms)",
    buckets=(1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0),
)

DEFAULT_RAW_TOPICS = (
    "raw.trades.binance.v1",
    "raw.trades.okx.v1",
    "raw.trades.coinbase.v1",
    "raw.trades.kraken.v1",
)


def infer_source_from_topic(topic_name: str) -> str:
    if topic_name.startswith("raw.trades."):
        parts = topic_name.split(".")
        if len(parts) >= 3:
            return parts[2]
    if topic_name.startswith("raw.eth."):
        return "eth"
    return "unknown"


class NormalizerEngine:
    """Stateful normalizer combining contract validation, TTL dedup, and trade_id gap tracking."""

    def __init__(self, *, dedup_ttl_us: int = 600_000_000, dedup_max_size: int = 500_000) -> None:
        self.log = get_logger("normalizer.local")
        self.dedup = TtlDedupSet(ttl_us=dedup_ttl_us, max_size=dedup_max_size)
        self.gaps = TradeGapTracker()

    def process_raw_message(
        self,
        raw_value: bytes | str,
        *,
        source_topic: str,
        partition: int | None = None,
        offset: int | None = None,
        key: str | None = None,
        current_us: int | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        text = raw_value.decode("utf-8", errors="replace") if isinstance(raw_value, bytes) else raw_value
        source = infer_source_from_topic(source_topic)
        NORMALIZER_IN.labels(source=source).inc()

        trades, dlqs = normalize_envelope(
            text,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )
        for dlq in dlqs:
            NORMALIZER_DLQ.labels(source=source, reason=dlq.get("error_type", "OTHER")).inc()

        proc_us = current_us if current_us is not None else now_us()
        accepted: list[dict[str, Any]] = []
        for trade in trades:
            lag_ms = max(0.0, (proc_us - int(trade["ingest_ts_us"])) / 1000.0)
            NORMALIZER_LAG_MS.observe(lag_ms)
            if self.dedup.is_duplicate(trade["event_id"], current_us=proc_us):
                NORMALIZER_DUPLICATES.labels(source=trade["exchange"]).inc()
                continue
            self.gaps.observe(trade["exchange"], trade["native_symbol"], trade["trade_id"])
            NORMALIZER_OUT.labels(source=trade["exchange"]).inc()
            accepted.append(trade)
        return accepted, dlqs


class LocalNormalizerRunner:
    def __init__(
        self,
        *,
        group_id: str = "cg-normalizer",
        from_beginning: bool = False,
        cfg: dict[str, Any] | None = None,
    ) -> None:
        self.cfg = cfg or load_config()
        self.group_id = group_id
        self.from_beginning = from_beginning
        self.engine = NormalizerEngine()
        self._running = True
        self.log = get_logger("normalizer.runner")

    def stop(self) -> None:
        self._running = False

    def run(self) -> None:
        for sig_name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                signal.signal(sig, lambda _s, _f: self.stop())

        check_topic("canonical.trades.v1")
        check_topic("dlq.normalizer.v1")
        consumer = make_consumer(
            self.group_id,
            DEFAULT_RAW_TOPICS,
            from_beginning=self.from_beginning,
            cfg=self.cfg,
            **{"enable.auto.commit": False},
        )
        producer = make_producer(cfg=self.cfg)
        try:
            while self._running:
                msg = consumer.poll(0.5)
                if msg is None:
                    continue
                if msg.error():
                    if is_real_error(msg.error()):
                        self.log.error("kafka error: %s", msg.error())
                    continue
                raw_key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
                trades, dlqs = self.engine.process_raw_message(
                    msg.value(),
                    source_topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    key=raw_key,
                )
                for trade in trades:
                    produce_json(producer, "canonical.trades.v1", trade, key=trade["symbol"])
                for dlq in dlqs:
                    produce_json(producer, "dlq.normalizer.v1", dlq, key=dlq["source_topic"])
                producer.flush(2.0)
                consumer.commit(asynchronous=False)
        finally:
            producer.flush(5.0)
            consumer.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run pure-Python normalizer worker.")
    parser.add_argument("--group-id", default="cg-normalizer")
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--metrics-port", type=int, default=9100)
    args = parser.parse_args()
    start_metrics_server(args.metrics_port)
    LocalNormalizerRunner(group_id=args.group_id, from_beginning=args.from_beginning).run()


if __name__ == "__main__":
    main()
