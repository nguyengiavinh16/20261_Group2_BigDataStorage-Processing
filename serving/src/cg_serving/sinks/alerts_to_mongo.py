"""Kafka alerts.v1 / replay.alerts.v1 -> MongoDB alerts, alerts_replay, and cases."""

from __future__ import annotations

import json
from typing import Any

from cg_serving.sinks.features_to_mongo import SINK_WRITTEN, write_feature_window
from cryptoguard_common.features import severity


def prepare_alert_doc(raw_alert: dict[str, Any]) -> dict[str, Any]:
    alert_id = str(raw_alert.get("alert_id") or "").strip()
    if not alert_id:
        raise ValueError("Alert missing alert_id")
    exchange = str(raw_alert.get("exchange") or "").strip().lower()
    symbol = str(raw_alert.get("symbol") or "").strip().upper()
    alert_type = str(raw_alert.get("alert_type") or "").strip()
    if not exchange or not symbol or not alert_type:
        raise ValueError("Alert missing exchange, symbol, or alert_type")

    risk_score = float(raw_alert.get("risk_score", 0.0))
    doc = {k: v for k, v in raw_alert.items() if k != "_id"}
    doc["alert_id"] = alert_id
    doc["exchange"] = exchange
    doc["symbol"] = symbol
    doc["alert_type"] = alert_type
    doc["risk_score"] = round(risk_score, 4)
    doc["severity"] = str(raw_alert.get("severity") or severity(risk_score))
    doc["case_id"] = str(
        raw_alert.get("case_id") or f"{symbol}:{exchange}:{raw_alert['window_start_ts_us']}"
    )
    doc.setdefault("reasons", [])
    doc.setdefault("evidence", {})
    return doc


def build_case_update_ops(alert_doc: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    filt = {"_id": alert_doc["case_id"]}
    update = {
        "$setOnInsert": {
            "case_id": alert_doc["case_id"],
            "symbol": alert_doc["symbol"],
            "exchange": alert_doc["exchange"],
            "status": "open",
        },
        "$addToSet": {"alert_types": alert_doc["alert_type"]},
        "$inc": {"alert_count": 1},
        "$min": {"first_alert_ts_us": int(alert_doc["detected_at_ts_us"])},
        "$max": {
            "last_alert_ts_us": int(alert_doc["detected_at_ts_us"]),
            "max_risk": float(alert_doc["risk_score"]),
        },
    }
    return filt, update


def merge_alert_into_case_in_memory(
    existing_case: dict[str, Any] | None, alert_doc: dict[str, Any]
) -> dict[str, Any]:
    clean = prepare_alert_doc(alert_doc)
    det_us = int(clean["detected_at_ts_us"])
    if existing_case is None:
        return {
            "case_id": clean["case_id"],
            "symbol": clean["symbol"],
            "exchange": clean["exchange"],
            "status": "open",
            "first_alert_ts_us": det_us,
            "last_alert_ts_us": det_us,
            "max_risk": float(clean["risk_score"]),
            "alert_types": [clean["alert_type"]],
            "alert_count": 1,
        }
    merged = dict(existing_case)
    types = list(merged.get("alert_types", []))
    if clean["alert_type"] not in types:
        types.append(clean["alert_type"])
    merged["alert_types"] = types
    merged["alert_count"] = int(merged.get("alert_count", 0)) + 1
    merged["first_alert_ts_us"] = min(int(merged.get("first_alert_ts_us", det_us)), det_us)
    merged["last_alert_ts_us"] = max(int(merged.get("last_alert_ts_us", det_us)), det_us)
    merged["max_risk"] = max(float(merged.get("max_risk", 0.0)), float(clean["risk_score"]))
    return merged


def process_alert_message(
    db: Any,
    raw_alert: dict[str, Any],
    *,
    mode: str = "live",
    redis_client: Any | None = None,
) -> dict[str, Any]:
    doc = prepare_alert_doc(raw_alert)
    coll = "alerts_replay" if mode == "replay" else "alerts"
    db[coll].update_one({"_id": doc["alert_id"]}, {"$set": {**doc, "_id": doc["alert_id"]}}, upsert=True)
    SINK_WRITTEN.labels(sink=coll).inc()
    if mode == "live":
        filt, upd = build_case_update_ops(doc)
        db["cases"].update_one(filt, upd, upsert=True)
        SINK_WRITTEN.labels(sink="cases").inc()

        ev = doc.get("evidence")
        if isinstance(ev, dict) and ev:
            try:
                write_feature_window(
                    db,
                    redis_client,
                    {
                        "symbol": doc["symbol"],
                        "exchange": doc["exchange"],
                        "window_seconds": 60,
                        "window_start_ts_us": doc["window_start_ts_us"],
                        "window_end_ts_us": doc["window_end_ts_us"],
                        **ev,
                    },
                )
            except Exception:  # noqa: BLE001
                pass
    return doc


def dumps_safe(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False)
