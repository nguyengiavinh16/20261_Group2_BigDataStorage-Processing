"""Pure mapping from Kafka messages to Mongo write operations (MLS-04).

No Kafka or pymongo imports: `sink.py` turns the `Op` objects returned here into driver calls.
The contract validator is passed in, so the logic runs in unit tests without jsonschema.

Idempotency (Kafka delivers at-least-once):
  * alerts / replay alerts / features: replace by a deterministic `_id`, so a redelivered message
    overwrites the same document.
  * cases: a pipeline update that keeps a SET of alert ids. alert_count is the size of that set,
    not an increment, so redelivery never double-counts.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

LIVE_ROUTES = {"alerts.v1": "alert", "features.symbol_1m.v1": "features"}
REPLAY_ROUTES = {"replay.alerts.v1": "alert"}
CONTRACTS = {"alert": "alert.v1", "features": "symbol_features_1m.v1"}
US_PER_MINUTE = 60_000_000

Validator = Callable[[dict, str], None]


@dataclass(frozen=True)
class Op:
    collection: str
    kind: str  # "replace" | "pipeline_update" | "update_many"
    filter: dict
    payload: Any


class InvalidMessage(Exception):
    """Message is dropped and counted (never crashes the sink). `reason` is a stable label."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def routes_for(mode: str) -> dict[str, str]:
    if mode == "live":
        return LIVE_ROUTES
    if mode == "replay":
        return REPLAY_ROUTES
    raise ValueError(f"unknown mode {mode!r}")


# ---------- documents ----------
def alert_doc(alert: dict) -> dict:
    return {**alert, "_id": alert["alert_id"]}


def case_pipeline(alert: dict) -> list[dict]:
    """Pipeline update for the `cases` document of this alert's case_id (see module docstring).

    first/last use event time (window bounds), so the case timeline does not depend on replay speed.
    """
    ws = int(alert["window_start_ts_us"])
    we = int(alert["window_end_ts_us"])
    return [
        {
            "$set": {
                "symbol": {"$ifNull": ["$symbol", alert["symbol"]]},
                "exchange": {"$ifNull": ["$exchange", alert["exchange"]]},
                # an alert means the case is active: reopen it if the stale-closer shut it earlier
                # (late or backlogged alerts can arrive after the wall-clock close ran)
                "status": "open",
                "first_alert_ts_us": {"$min": [{"$ifNull": ["$first_alert_ts_us", ws]}, ws]},
                "last_alert_ts_us": {"$max": [{"$ifNull": ["$last_alert_ts_us", we]}, we]},
                "max_risk": {
                    "$max": [{"$ifNull": ["$max_risk", 0]}, float(alert["risk_score"])]
                },
                "alert_ids": {
                    "$setUnion": [{"$ifNull": ["$alert_ids", []]}, [alert["alert_id"]]]
                },
                "alert_types": {
                    "$setUnion": [{"$ifNull": ["$alert_types", []]}, [alert["alert_type"]]]
                },
            }
        },
        {"$set": {"alert_count": {"$size": "$alert_ids"}}},
    ]


def feature_key(f: dict) -> str:
    return f"{f['symbol']}|{f['exchange']}|{f['window_seconds']}|{f['window_start_ts_us']}"


def feature_doc(f: dict) -> dict:
    """`computed_at` is a real Date so the 7-day TTL index works (mongo_schema.py)."""
    computed = datetime.fromtimestamp(int(f["computed_at_ts_us"]) / 1_000_000, tz=timezone.utc)
    return {**f, "_id": feature_key(f), "computed_at": computed}


# ---------- operations ----------
def alert_ops(alert: dict, *, mode: str) -> list[Op]:
    is_replay = alert.get("replay_run_id") is not None
    if mode == "live":
        if is_replay:
            raise InvalidMessage("replay_in_live")
        return [
            Op("alerts", "replace", {"_id": alert["alert_id"]}, alert_doc(alert)),
            Op("cases", "pipeline_update", {"_id": alert["case_id"]}, case_pipeline(alert)),
        ]
    if not is_replay:
        raise InvalidMessage("live_in_replay")
    return [Op("alerts_replay", "replace", {"_id": alert["alert_id"]}, alert_doc(alert))]


def feature_ops(features: dict) -> list[Op]:
    if features.get("replay_run_id") is not None:
        raise InvalidMessage("replay_in_live")
    doc = feature_doc(features)
    return [Op("symbol_features_recent", "replace", {"_id": doc["_id"]}, doc)]


def close_stale_op(now_us: int, case_merge_minutes: int) -> Op:
    """Cases with no alert for `case_merge_minutes` are closed (live mode only, wall clock)."""
    cutoff = int(now_us) - case_merge_minutes * US_PER_MINUTE
    return Op(
        "cases",
        "update_many",
        {"status": "open", "last_alert_ts_us": {"$lt": cutoff}},
        {"$set": {"status": "closed"}},
    )


def process_message(topic: str, raw: bytes | str, *, mode: str, validate: Validator) -> list[Op]:
    routes = routes_for(mode)
    if topic not in routes:
        raise InvalidMessage("unexpected_topic")
    try:
        record = json.loads(raw)
    except (ValueError, TypeError) as exc:
        raise InvalidMessage("bad_json") from exc
    if not isinstance(record, dict):
        raise InvalidMessage("not_an_object")
    kind = routes[topic]
    try:
        validate(record, CONTRACTS[kind])
    except ValueError as exc:  # ContractError is a ValueError
        raise InvalidMessage("schema") from exc
    if kind == "alert":
        return alert_ops(record, mode=mode)
    return feature_ops(record)
