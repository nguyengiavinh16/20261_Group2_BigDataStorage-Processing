"""Kafka -> MongoDB sink (MLS-04): `python -m cg_serving.sink --mode live|replay`."""

from __future__ import annotations

import argparse
import json
import signal

from cg_serving.mongo_schema import apply as apply_indexes
from cg_serving.sinks.alerts_to_mongo import process_alert_message
from cg_serving.sinks.features_to_mongo import write_feature_window
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import is_valid, replay_topic
from cryptoguard_common.kafka_io import is_real_error, make_consumer
from cryptoguard_common.log import get_logger
from cryptoguard_common.metrics import start_metrics_server

log = get_logger("cg_serving.sink")


def run_sink(*, mode: str = "live", metrics_port: int = 9104) -> None:
    import redis  # type: ignore[import-untyped]
    from pymongo import MongoClient

    cfg = load_config()
    start_metrics_server(metrics_port)
    mongo_client = MongoClient(cfg["mongo"]["uri"])
    db = mongo_client[cfg["mongo"]["db"]]
    apply_indexes(db)

    redis_client = None
    try:
        redis_client = redis.Redis.from_url(cfg["redis"]["url"], decode_responses=True)
    except Exception:  # noqa: BLE001
        pass

    prefix = cfg["replay"]["topic_prefix"]
    alert_topic = replay_topic("alerts.v1", prefix) if mode == "replay" else "alerts.v1"
    topics = [alert_topic]
    if mode == "live":
        topics.append("features.symbol_1m.v1")

    consumer = make_consumer(f"cg-serving-sink-{mode}", topics, from_beginning=True, cfg=cfg, **{"enable.auto.commit": False})
    running = True

    def _stop(*_args) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                if msg and is_real_error(msg.error()):
                    log.error("kafka error: %s", msg.error())
                continue
            try:
                raw = json.loads(msg.value())
                if msg.topic() == alert_topic:
                    if is_valid(raw, "alert.v1"):
                        process_alert_message(db, raw, mode=mode, redis_client=redis_client)
                elif msg.topic() == "features.symbol_1m.v1":
                    if is_valid(raw, "symbol_features_1m.v1"):
                        write_feature_window(db, redis_client, raw)
                consumer.commit(asynchronous=False)
            except Exception as exc:  # noqa: BLE001
                log.warning("sink error on %s: %s", msg.topic(), exc)
    finally:
        consumer.close()
        mongo_client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="CryptoGuard Kafka -> MongoDB sink (MLS-04)")
    parser.add_argument("--mode", choices=["live", "replay"], default="live")
    parser.add_argument("--metrics-port", type=int, default=9104)
    args = parser.parse_args()
    run_sink(mode=args.mode, metrics_port=args.metrics_port)


if __name__ == "__main__":
    main()
