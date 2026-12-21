"""Kafka → MongoDB sink (MLS-04). Engine wiring only; the logic lives in sink_logic.py.

    python -m cg_serving.sink --mode live|replay [--max-messages N]

live:   alerts.v1 → alerts (+ upsert cases), features.symbol_1m.v1 → symbol_features_recent
replay: replay alerts/features → alerts_replay, cases_replay, symbol_features_replay (isolated)

Delivery is at-least-once; writes are idempotent (see sink_logic.py). Offsets are committed only
after a bulk write succeeds, so a crash replays the batch instead of losing it. Invalid messages are
logged and counted, never written and never crash the process.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import datetime

from cg_serving import obs
from cg_serving.sink_logic import (
    InvalidMessage,
    Op,
    apply_case_update,
    close_stale_op,
    process_message,
    routes_for,
)
from cryptoguard_common.timeutil import now_us, us_to_iso

CLOSE_INTERVAL_S = 30.0


def _storage_payload(op: Op) -> dict:
    if op.collection in {"alerts", "alerts_replay"}:
        return {**op.payload, "_stored_at_ts_us": now_us()}
    if op.collection == "symbol_features_replay":
        # Historical computed_at_ts_us is preserved in the contract. Retain replay charts
        # for seven days after arrival instead of expiring them as soon as they are loaded.
        return {**op.payload, "computed_at": datetime.fromisoformat(us_to_iso(now_us()))}
    return op.payload


def _to_driver_op(op: Op):
    from pymongo import ReplaceOne, UpdateMany, UpdateOne

    if op.kind == "replace":
        return ReplaceOne(op.filter, _storage_payload(op), upsert=True)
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


class MongoSinkProcessor:
    """One message at a time into any store with `find_one` and `replace_one` (offline demo, mongomock).

    Same mapping and validation as the Kafka sink (both go through `process_message`); only the write
    differs: no bulk calls, and cases are merged in Python (`apply_case_update`) because the demo's
    in-memory Mongo cannot run pipeline updates. Returns "ok", "duplicate" (same _id already stored,
    rewritten with identical content) or "invalid" (counted and dropped, never raises).
    """

    def __init__(self, db, *, mode: str, validate=None):
        routes_for(mode)  # fail fast on a bad mode
        self.db, self.mode, self._validate = db, mode, validate

    def process_message(self, topic: str, raw: bytes | str) -> str:
        validate = self._validate
        if validate is None:
            from cryptoguard_common.contracts import validate  # noqa: PLC0415 (heavy, lazy)
        try:
            ops = process_message(topic, raw, mode=self.mode, validate=validate)
        except InvalidMessage:
            obs.SINK_MESSAGES.labels(topic=topic, result="invalid").inc()
            obs.SINK_INVALID.labels(topic=topic).inc()
            return "invalid"
        record = json.loads(raw)
        first = ops[0]
        duplicate = self.db[first.collection].find_one(first.filter) is not None
        for op in ops:
            self._apply(op, record)
        obs.SINK_MESSAGES.labels(topic=topic, result="ok").inc()
        return "duplicate" if duplicate else "ok"

    def _apply(self, op: Op, record: dict) -> None:
        collection = self.db[op.collection]
        if op.kind == "replace":
            collection.replace_one(op.filter, _storage_payload(op), upsert=True)
        elif op.kind == "pipeline_update":  # only the case upsert uses this kind
            merged = apply_case_update(collection.find_one(op.filter), record)
            merged["_id"] = op.filter["_id"]
            collection.replace_one(op.filter, merged, upsert=True)
        else:
            raise ValueError(f"MongoSinkProcessor cannot apply {op.kind!r}")


def run(mode: str, *, batch: int = 500, max_messages: int | None = None) -> None:
    from confluent_kafka import Consumer
    from pymongo import MongoClient

    from cryptoguard_common.config import load_config
    from cryptoguard_common.contracts import validate
    from cryptoguard_common.log import get_logger, log_kv
    from cryptoguard_common.timeutil import now_us

    cfg = load_config()
    if batch < 1 or (max_messages is not None and max_messages < 0):
        raise ValueError("batch must be positive; max_messages must be nonnegative")
    log = get_logger("cg.sink")
    db = MongoClient(cfg["mongo"]["uri"])[cfg["mongo"]["db"]]
    consumer = Consumer(
        {
            "bootstrap.servers": cfg["kafka"]["bootstrap_servers"],
            "group.id": f"cg-sink-{mode}",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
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
            remaining = batch if max_messages is None else min(batch, max_messages - processed)
            msgs = consumer.consume(num_messages=remaining, timeout=1.0)
            ops: list[Op] = []
            for msg in msgs:
                processed += 1
                if msg.error():
                    log_kv(log, logging.ERROR, "kafka_error", error=str(msg.error()))
                    continue
                topic = msg.topic()
                try:
                    ops.extend(process_message(topic, msg.value(), mode=mode, validate=validate))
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
                # Explicitly store positions after Mongo succeeds, including during a rebalance.
                for msg in msgs:
                    if not msg.error():
                        consumer.store_offsets(message=msg)
                consumer.commit(asynchronous=False)
            if mode == "live" and time.monotonic() - last_close > CLOSE_INTERVAL_S:
                close = close_stale_op(now_us(), gap_minutes)
                db[close.collection].update_many(close.filter, close.payload)
                last_close = time.monotonic()
    finally:
        consumer.close()


def main(argv: list[str] | None = None) -> None:
    from prometheus_client import start_http_server

    from cg_serving.settings import settings

    parser = argparse.ArgumentParser(description="Kafka → MongoDB sink (MLS-04)")
    parser.add_argument("--mode", choices=["live", "replay"], required=True)
    parser.add_argument("--batch", type=int, default=500)
    parser.add_argument("--max-messages", type=int, default=None)
    args = parser.parse_args(argv)
    start_http_server(settings()["sink_metrics_port"])
    run(args.mode, batch=args.batch, max_messages=args.max_messages)


if __name__ == "__main__":
    main()
