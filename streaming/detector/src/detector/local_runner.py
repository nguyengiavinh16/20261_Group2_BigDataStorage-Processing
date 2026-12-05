"""Pure-Python Kafka detector runner (`python -m detector.local_runner --mode live|replay`)."""

from __future__ import annotations

import argparse
import json
import signal
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import replay_topic, topic as check_topic
from cryptoguard_common.kafka_io import is_real_error, make_consumer, make_producer, produce_json
from cryptoguard_common.log import get_logger
from cryptoguard_common.metrics import start_metrics_server
from detector.engine import DetectorEngine


class LocalDetectorRunner:
    def __init__(
        self,
        *,
        mode: str = "live",
        group_id: str | None = None,
        from_beginning: bool = False,
        cfg: dict[str, Any] | None = None,
    ) -> None:
        self.cfg = cfg or load_config()
        self.mode = mode
        prefix = self.cfg["replay"]["topic_prefix"]
        self.in_topic = (
            replay_topic("canonical.trades.v1", prefix) if mode == "replay" else "canonical.trades.v1"
        )
        self.feat_topic = (
            replay_topic("features.symbol_1m.v1", prefix)
            if mode == "replay"
            else "features.symbol_1m.v1"
        )
        self.alert_topic = (
            replay_topic("alerts.v1", prefix) if mode == "replay" else "alerts.v1"
        )
        self.dlq_topic = "dlq.detector.v1"
        for t in (self.in_topic, self.feat_topic, self.alert_topic, self.dlq_topic):
            check_topic(t)

        self.group_id = group_id or f"cg-detector-{mode}"
        self.from_beginning = from_beginning
        self.engine = DetectorEngine(cfg=self.cfg, use_external_services=(mode == "live"))
        self._running = True
        self.log = get_logger("detector.local")

    def stop(self) -> None:
        self._running = False

    def run(self) -> None:
        for sig_name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                signal.signal(sig, lambda _s, _f: self.stop())

        consumer = make_consumer(
            self.group_id,
            [self.in_topic],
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
                try:
                    trade = json.loads(msg.value())
                    outputs = self.engine.process_trade(trade)
                    for kind, payload in outputs:
                        if kind == "features":
                            produce_json(producer, self.feat_topic, payload, key=payload["symbol"])
                        elif kind == "alert":
                            produce_json(producer, self.alert_topic, payload, key=payload["case_id"])
                        elif kind == "late":
                            dlq = {
                                "schema_version": "1.0",
                                "error_type": "LATE_EVENT",
                                "error_message": "trade arrived past watermark",
                                "source_topic": msg.topic(),
                                "source_partition": msg.partition(),
                                "source_offset": msg.offset(),
                                "source_key": payload.get("symbol"),
                                "raw_value": json.dumps(payload)[:65536],
                                "detected_at_ts_us": payload["ingest_ts_us"],
                                "detected_by": "detector.local",
                            }
                            produce_json(producer, self.dlq_topic, dlq, key=msg.topic())
                except Exception as exc:  # noqa: BLE001
                    self.log.warning("detector record failed: %s", exc)
                producer.flush(2.0)
                consumer.commit(asynchronous=False)
        finally:
            for kind, payload in self.engine.flush_all():
                if kind == "features":
                    produce_json(producer, self.feat_topic, payload, key=payload["symbol"])
                elif kind == "alert":
                    produce_json(producer, self.alert_topic, payload, key=payload["case_id"])
            producer.flush(5.0)
            consumer.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run pure-Python detector worker.")
    parser.add_argument("--mode", choices=["live", "replay"], default="live")
    parser.add_argument("--group-id", default=None)
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--metrics-port", type=int, default=9100)
    args = parser.parse_args()
    start_metrics_server(args.metrics_port)
    LocalDetectorRunner(
        mode=args.mode, group_id=args.group_id, from_beginning=args.from_beginning
    ).run()


if __name__ == "__main__":
    main()
