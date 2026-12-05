"""Kafka features.symbol_1m.v1 -> MongoDB symbol_features_recent + Redis features:last."""

from __future__ import annotations

import argparse
import json
import signal
from datetime import datetime, timezone
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import is_valid
from cryptoguard_common.kafka_io import is_real_error, make_consumer
from cryptoguard_common.log import get_logger
from cryptoguard_common.metrics import Counter, start_metrics_server

log = get_logger("cg_serving.sinks.features")
SINK_WRITTEN = Counter("cg_sink_written_total", "Records written by serving sink", ["sink"])
COLLECTION_NAME = "symbol_features_recent"


def normalize_feature_doc(raw: dict[str, Any]) -> dict[str, Any]:
    exchange = str(raw.get("exchange") or "").strip().lower()
    symbol = str(raw.get("symbol") or "").strip().upper()
    ws_ts = raw.get("window_start_ts_us")
    if not exchange or not symbol or ws_ts is None:
        raise ValueError("Feature missing exchange, symbol, or window_start_ts_us")
    doc = {k: v for k, v in raw.items() if k != "_id"}
    doc["exchange"] = exchange
    doc["symbol"] = symbol
    doc["window_start_ts_us"] = int(ws_ts)
    doc["window_seconds"] = int(raw.get("window_seconds") or 60)
    return doc


def write_feature_window(
    db: Any | None,
    redis_client: Any | None,
    feature_raw: dict[str, Any],
) -> dict[str, Any]:
    doc = normalize_feature_doc(feature_raw)
    if db is not None:
        mongo_doc = {**doc, "computed_at": datetime.now(tz=timezone.utc)}
        db[COLLECTION_NAME].update_one(
            {
                "symbol": doc["symbol"],
                "exchange": doc["exchange"],
                "window_start_ts_us": doc["window_start_ts_us"],
            },
            {"$set": mongo_doc},
            upsert=True,
        )
        SINK_WRITTEN.labels(sink=COLLECTION_NAME).inc()
    if redis_client is not None:
        key = f"features:last:{doc['exchange']}:{doc['symbol']}"
        try:
            redis_client.set(key, json.dumps(doc, ensure_ascii=False), ex=86400)
            SINK_WRITTEN.labels(sink="features_redis").inc()
        except Exception as exc:  # noqa: BLE001
            log.warning("Redis write failed %s: %s", key, exc)
    return doc


def main() -> None:
    import redis  # type: ignore[import-untyped]
    from pymongo import MongoClient

    parser = argparse.ArgumentParser()
    parser.add_argument("--metrics-port", type=int, default=9105)
    args = parser.parse_args()
    cfg = load_config()
    start_metrics_server(args.metrics_port)
    client = MongoClient(cfg["mongo"]["uri"])
    db = client[cfg["mongo"]["db"]]
    r = redis.Redis.from_url(cfg["redis"]["url"], decode_responses=True)
    consumer = make_consumer("cg-feature-sink", ["features.symbol_1m.v1"], from_beginning=True, cfg=cfg)
    running = True
    signal.signal(signal.SIGINT, lambda *_: None)
    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                if msg and is_real_error(msg.error()):
                    log.error("kafka error: %s", msg.error())
                continue
            try:
                raw = json.loads(msg.value())
                if is_valid(raw, "symbol_features_1m.v1"):
                    write_feature_window(db, r, raw)
            except Exception as exc:  # noqa: BLE001
                log.warning("skipping invalid feature record: %s", exc)
    finally:
        consumer.close()
        client.close()


if __name__ == "__main__":
    main()
