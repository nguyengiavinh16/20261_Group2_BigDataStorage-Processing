"""Kafka -> MongoDB sink (MLS-04).

    python -m cg_serving.sink --mode live|replay

- live:   alerts.v1 -> 'alerts' (+ upsert 'cases'), features.symbol_1m.v1 -> 'symbol_features_recent'
- replay: replay.alerts.v1 -> 'alerts_replay', replay.features.symbol_1m.v1 -> ignored
Rules: validate every message against its contract (invalid -> log + count, do not crash);
idempotent upserts (_id = alert_id; features keyed by symbol/exchange/window_start);
commit offsets only after writes succeed.
"""

from __future__ import annotations

import argparse
import json
import signal
import time
from datetime import datetime
from typing import Any

from prometheus_client import Counter, start_http_server

from cg_serving.mongo_schema import apply as apply_mongo_indexes
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic, validate
from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import US_PER_SECOND, UTC, now_us

log = get_logger("cg_serving.sink")

SINK_MESSAGES = Counter(
    "cg_sink_messages_total",
    "Kafka messages handled by Mongo sink",
    ["topic", "result"],
)
SINK_INVALID = Counter(
    "cg_sink_invalid_total",
    "Invalid messages rejected by Mongo sink",
    ["topic"],
)

LIVE_TOPICS = ("alerts.v1", "features.symbol_1m.v1")
REPLAY_TOPICS = ("replay.alerts.v1", "replay.features.symbol_1m.v1")


def alert_to_mongo_doc(alert: dict[str, Any]) -> dict[str, Any]:
    """Validate Alert v1 and attach MongoDB _id = alert_id."""
    doc = dict(alert)
    validate(doc, "alert.v1")
    return {**doc, "_id": doc["alert_id"]}


def feature_to_mongo_doc(feature: dict[str, Any]) -> dict[str, Any]:
    """Validate SymbolFeatures1m v1 and attach _id + UTC Date `computed_at` for 7-day TTL."""
    doc = dict(feature)
    validate(doc, "symbol_features_1m.v1")
    computed_dt = datetime.fromtimestamp(doc["computed_at_ts_us"] / 1_000_000.0, tz=UTC)
    return {
        **doc,
        "_id": f"{doc['symbol']}:{doc['exchange']}:{doc['window_start_ts_us']}",
        "computed_at": computed_dt,
    }


def merge_case_doc(
    existing: dict[str, Any] | None,
    alert: dict[str, Any],
    *,
    is_new_alert: bool,
) -> dict[str, Any]:
    """Idempotently aggregate an Alert v1 into its parent Case document."""
    case_id = alert["case_id"]
    w_start = int(alert["window_start_ts_us"])
    risk = float(alert["risk_score"])
    a_type = str(alert["alert_type"])

    if existing is None:
        return {
            "_id": case_id,
            "case_id": case_id,
            "symbol": alert["symbol"],
            "exchange": alert["exchange"],
            "status": "open",
            "first_alert_ts_us": w_start,
            "last_alert_ts_us": w_start,
            "max_risk": risk,
            "alert_types": [a_type],
            "alert_count": 1,
        }

    types = sorted(set(existing.get("alert_types", [])) | {a_type})
    count = int(existing.get("alert_count", 0)) + (1 if is_new_alert else 0)
    return {
        "_id": case_id,
        "case_id": case_id,
        "symbol": existing.get("symbol", alert["symbol"]),
        "exchange": existing.get("exchange", alert["exchange"]),
        "status": "open",
        "first_alert_ts_us": min(int(existing["first_alert_ts_us"]), w_start),
        "last_alert_ts_us": max(int(existing["last_alert_ts_us"]), w_start),
        "max_risk": max(float(existing["max_risk"]), risk),
        "alert_types": types,
        "alert_count": count,
    }


def close_stale_cases(
    cases_collection: Any,
    *,
    now_ts_us: int,
    case_merge_minutes: int = 30,
) -> int:
    """Mark open cases as closed if no alert has arrived within case_merge_minutes."""
    cutoff = int(now_ts_us) - int(case_merge_minutes) * 60 * US_PER_SECOND
    res = cases_collection.update_many(
        {"status": "open", "last_alert_ts_us": {"$lt": cutoff}},
        {"$set": {"status": "closed"}},
    )
    return int(getattr(res, "modified_count", 0))


class MongoSinkProcessor:
    """Stateless-per-message processor writing validated alerts/features to MongoDB."""

    def __init__(self, db: Any, *, mode: str = "live", case_merge_minutes: int = 30) -> None:
        if mode not in ("live", "replay"):
            raise ValueError(f"mode must be 'live' or 'replay', got {mode!r}")
        self.db = db
        self.mode = mode
        self.case_merge_minutes = int(case_merge_minutes)

    def _record_metric(self, topic_name: str, result: str) -> str:
        SINK_MESSAGES.labels(topic_name, result).inc()
        if result == "invalid":
            SINK_INVALID.labels(topic_name).inc()
        return result

    def process_message(self, topic_name: str, raw_value: bytes | str) -> str:
        text = raw_value.decode("utf-8", errors="replace") if isinstance(raw_value, bytes) else raw_value
        try:
            payload = json.loads(text)
            if not isinstance(payload, dict):
                raise ValueError("message payload must be a JSON object")
        except (ValueError, TypeError) as exc:
            log.warning(f"sink invalid JSON on {topic_name}: {exc}")
            return self._record_metric(topic_name, "invalid")

        if self.mode == "live":
            if topic_name == "alerts.v1":
                if payload.get("replay_run_id"):
                    log.warning("ignoring replay-tagged alert on live topic")
                    return self._record_metric(topic_name, "invalid")
                try:
                    doc = alert_to_mongo_doc(payload)
                except Exception as exc:  # noqa: BLE001
                    log.warning(f"sink invalid alert.v1: {exc}")
                    return self._record_metric(topic_name, "invalid")

                res = self.db["alerts"].replace_one({"_id": doc["_id"]}, doc, upsert=True)
                is_new = getattr(res, "upserted_id", None) is not None or (
                    getattr(res, "matched_count", 1) == 0
                )
                existing_case = self.db["cases"].find_one({"_id": doc["case_id"]})
                case_doc = merge_case_doc(existing_case, payload, is_new_alert=is_new)
                self.db["cases"].replace_one({"_id": case_doc["_id"]}, case_doc, upsert=True)
                return self._record_metric(topic_name, "ok" if is_new else "duplicate")

            if topic_name == "features.symbol_1m.v1":
                if payload.get("replay_run_id"):
                    return self._record_metric(topic_name, "invalid")
                try:
                    fdoc = feature_to_mongo_doc(payload)
                except Exception as exc:  # noqa: BLE001
                    log.warning(f"sink invalid symbol_features_1m.v1: {exc}")
                    return self._record_metric(topic_name, "invalid")
                self.db["symbol_features_recent"].replace_one(
                    {"symbol": fdoc["symbol"], "exchange": fdoc["exchange"], "window_start_ts_us": fdoc["window_start_ts_us"]},
                    fdoc,
                    upsert=True,
                )
                return self._record_metric(topic_name, "ok")

            return self._record_metric(topic_name, "ignored")

        # mode == "replay"
        if topic_name == "replay.alerts.v1":
            if not payload.get("replay_run_id"):
                log.warning("replay.alerts.v1 message missing replay_run_id")
                return self._record_metric(topic_name, "invalid")
            try:
                doc = alert_to_mongo_doc(payload)
            except Exception as exc:  # noqa: BLE001
                log.warning(f"sink invalid replay alert.v1: {exc}")
                return self._record_metric(topic_name, "invalid")
            res = self.db["alerts_replay"].replace_one({"_id": doc["_id"]}, doc, upsert=True)
            is_new = getattr(res, "upserted_id", None) is not None or (
                getattr(res, "matched_count", 1) == 0
            )
            return self._record_metric(topic_name, "ok" if is_new else "duplicate")

        return self._record_metric(topic_name, "ignored")


def run_sink(
    mode: str,
    *,
    group_id: str | None = None,
    from_beginning: bool = False,
    metrics_port: int = 9112,
    cfg: dict[str, Any] | None = None,
) -> None:
    from confluent_kafka import Consumer, KafkaError
    from pymongo import MongoClient

    c = cfg or load_config()
    if metrics_port > 0:
        start_http_server(metrics_port)

    db = MongoClient(c["mongo"]["uri"])[c["mongo"]["db"]]
    apply_mongo_indexes(db)

    topics = list(LIVE_TOPICS if mode == "live" else REPLAY_TOPICS)
    for t in topics:
        topic(t)

    case_merge_min = int(c.get("detector", {}).get("case_merge_minutes", 30))
    processor = MongoSinkProcessor(db, mode=mode, case_merge_minutes=case_merge_min)
    gid = group_id or f"cg-serving-sink-{mode}"
    consumer = Consumer(
        {
            "bootstrap.servers": c["kafka"]["bootstrap_servers"],
            "group.id": gid,
            "auto.offset.reset": "earliest" if from_beginning else "latest",
            "enable.auto.commit": False,
        }
    )

    running = True

    def _stop(_sig, _frame) -> None:
        nonlocal running
        running = False

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            signal.signal(sig, _stop)

    consumer.subscribe(topics)
    log.info(f"mongo sink started mode={mode} topics={topics} group_id={gid}")
    last_close_check = time.monotonic()

    try:
        while running:
            batch = consumer.consume(num_messages=100, timeout=1.0)
            if batch:
                for msg in batch:
                    err = msg.error()
                    if err:
                        if err.code() != KafkaError._PARTITION_EOF:
                            log.error(f"kafka error: {err}")
                        continue
                    processor.process_message(msg.topic(), msg.value() or b"")
                consumer.commit(asynchronous=False)

            if mode == "live" and time.monotonic() - last_close_check >= 60.0:
                close_stale_cases(
                    db["cases"],
                    now_ts_us=now_us(),
                    case_merge_minutes=case_merge_min,
                )
                last_close_check = time.monotonic()
    finally:
        consumer.close()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Kafka -> MongoDB sink (MLS-04)")
    parser.add_argument("--mode", choices=["live", "replay"], required=True)
    parser.add_argument("--group-id", default=None)
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--metrics-port", type=int, default=9112)
    args = parser.parse_args(argv)
    run_sink(
        args.mode,
        group_id=args.group_id,
        from_beginning=args.from_beginning,
        metrics_port=args.metrics_port,
    )


if __name__ == "__main__":
    main()
