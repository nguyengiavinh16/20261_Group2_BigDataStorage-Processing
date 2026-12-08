"""Kafka → MongoDB sink (MLS-04). Engine wiring only; the logic lives in sink_logic.py.

    python -m cg_serving.sink --mode live|replay [--max-messages N]

live:   alerts.v1 → alerts (+ upsert cases), features.symbol_1m.v1 → symbol_features_recent
replay: replay.alerts.v1 → alerts_replay (never touches alerts or cases)

Delivery is at-least-once; writes are idempotent (see sink_logic.py). Offsets are committed only
after a bulk write succeeds, so a crash replays the batch instead of losing it. Invalid messages are
logged and counted, never written and never crash the process.
"""

from __future__ import annotations

import argparse
import logging
import time

from cg_serving import obs
from cg_serving.sink_logic import InvalidMessage, Op, close_stale_op, process_message, routes_for

CLOSE_INTERVAL_S = 30.0


def _to_driver_op(op: Op):
    from pymongo import ReplaceOne, UpdateMany, UpdateOne

    if op.kind == "replace":
        return ReplaceOne(op.filter, op.payload, upsert=True)
    if op.kind == "pipeline_update":
        return UpdateOne(op.filter, op.payload, upsert=True)
    if op.kind == "update_many":
        return UpdateMany(op.filter, op.payload)
    raise ValueError(f"unknown op kind {op.kind!r}")


def _write(db, ops: list[Op]) -> None:
    """Group consecutive ops per collection, keep order inside each collection, one bulk call each."""
    by_collection: dict[str, list] = {}
    for op in ops:
        by_collection.setdefault(op.collection, []).append(_to_driver_op(op))
    for name, models in by_collection.items():
        if models:
            db[name].bulk_write(models, ordered=True)


def run(mode: str, *, batch: int = 500, max_messages: int | None = None) -> None:
    from confluent_kafka import Consumer
    from pymongo import MongoClient

    from cryptoguard_common.config import load_config
    from cryptoguard_common.contracts import validate
    from cryptoguard_common.log import get_logger, log_kv
    from cryptoguard_common.timeutil import now_us

    cfg = load_config()
    log = get_logger("cg.sink")
    db = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["db"]]
    consumer = Consumer(
        {
            "bootstrap.servers": cfg["kafka"]["bootstrap_servers"],
            "group.id": f"cg-sink-{mode}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe(sorted(routes_for(mode)))
    log_kv(log, logging.INFO, "sink_started", mode=mode, topics=sorted(routes_for(mode)))

    processed = 0
    last_close = 0.0
    gap_minutes = int(cfg["detector"]["case_merge_minutes"])
    try:
        while max_messages is None or processed < max_messages:
            msgs = consumer.consume(num_messages=batch, timeout=1.0)
            ops: list[Op] = []
            for msg in msgs:
                processed += 1
                if msg.error():
                    log_kv(log, logging.ERROR, "kafka_error", error=str(msg.error()))
                    continue
                topic = msg.topic()
                try:
                    ops.extend(
                        process_message(topic, msg.value(), mode=mode, validate=validate)
                    )
                    obs.SINK_MESSAGES.labels(topic=topic, result="ok").inc()
                except InvalidMessage as exc:
                    obs.SINK_MESSAGES.labels(topic=topic, result="invalid").inc()
                    obs.SINK_INVALID.labels(topic=topic).inc()
                    log_kv(
                        log,
                        logging.WARNING,
                        "invalid_message",
                        topic=topic,
                        reason=exc.reason,
                        offset=msg.offset(),
                    )
            if ops:
                _write(db, ops)
            if msgs:
                consumer.commit(asynchronous=False)  # only after the writes succeeded
            if mode == "live" and time.monotonic() - last_close > CLOSE_INTERVAL_S:
                close = close_stale_op(now_us(), gap_minutes)
                db[close.collection].update_many(close.filter, close.payload)
                last_close = time.monotonic()
    finally:
        consumer.close()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Kafka → MongoDB sink (MLS-04)")
    parser.add_argument("--mode", choices=["live", "replay"], required=True)
    parser.add_argument("--batch", type=int, default=500)
    parser.add_argument("--max-messages", type=int, default=None)
    args = parser.parse_args(argv)
    run(args.mode, batch=args.batch, max_messages=args.max_messages)


if __name__ == "__main__":
    main()
