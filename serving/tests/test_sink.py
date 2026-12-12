import json
from datetime import datetime

from cg_serving.sink import (
    MongoSinkProcessor,
    alert_to_mongo_doc,
    close_stale_cases,
    feature_to_mongo_doc,
    merge_case_doc,
)
from cryptoguard_common.timeutil import US_PER_SECOND, UTC, iso_to_us


class _UpdateRes:
    def __init__(self, upserted_id=None, matched_count: int = 0, modified_count: int = 0) -> None:
        self.upserted_id = upserted_id
        self.matched_count = matched_count
        self.modified_count = modified_count


class _FakeCollection:
    def __init__(self) -> None:
        self.docs: dict[str, dict] = {}

    def find_one(self, query: dict) -> dict | None:
        return self.docs.get(query["_id"])

    def replace_one(self, query: dict, doc: dict, upsert: bool = False) -> _UpdateRes:
        key = doc.get("_id") or query.get("_id") or (
            f"{query['symbol']}:{query['exchange']}:{query['window_start_ts_us']}"
        )
        existed = key in self.docs
        if existed or upsert:
            self.docs[key] = dict(doc)
        return _UpdateRes(upserted_id=None if existed else key, matched_count=1 if existed else 0)

    def update_many(self, filt: dict, update: dict) -> _UpdateRes:
        cutoff = filt["last_alert_ts_us"]["$lt"]
        modified = 0
        for doc in self.docs.values():
            if doc.get("status") == filt["status"] and doc.get("last_alert_ts_us", 0) < cutoff:
                doc.update(update["$set"])
                modified += 1
        return _UpdateRes(modified_count=modified)


class _FakeDB(dict):
    def __getitem__(self, name: str) -> _FakeCollection:
        if name not in self:
            self[name] = _FakeCollection()
        return super().__getitem__(name)


def _sample_alert(
    *,
    alert_id: str = "11111111-1111-4111-8111-111111111111",
    case_id: str = "PEPE-USDT:binance:1794812700000000",
    alert_type: str = "PUMP_SUSPECTED",
    risk_score: float = 0.85,
    window_start_ts_us: int = 1794812700000000,
    replay_run_id: str | None = None,
) -> dict:
    return {
        "schema_version": "1.0",
        "alert_id": alert_id,
        "case_id": case_id,
        "alert_type": alert_type,
        "symbol": "PEPE-USDT",
        "exchange": "binance",
        "window_start_ts_us": window_start_ts_us,
        "window_end_ts_us": window_start_ts_us + 60_000_000,
        "detected_at_ts_us": window_start_ts_us + 61_000_000,
        "risk_score": risk_score,
        "severity": "high" if risk_score < 0.9 else "critical",
        "reasons": [{"code": "VOLUME_Z_HIGH", "value": 6.5, "threshold": 5.0}],
        "rule_version": "pump-v1",
        "model_version": None,
        "replay_run_id": replay_run_id,
    }


def _sample_feature(replay_run_id: str | None = None) -> dict:
    ts = iso_to_us("2026-11-16T07:05:00Z")
    return {
        "schema_version": "1.0",
        "symbol": "PEPE-USDT",
        "exchange": "binance",
        "window_seconds": 60,
        "window_start_ts_us": ts,
        "window_end_ts_us": ts + 60_000_000,
        "trade_count": 25,
        "volume_base": 1000000.0,
        "volume_usd": 20000.0,
        "open": 0.00002,
        "high": 0.000026,
        "low": 0.00002,
        "close": 0.000025,
        "vwap": 0.000023,
        "price_change_pct": 25.0,
        "taker_buy_ratio": 0.9,
        "volume_z": 7.5,
        "baseline_volume_usd": 500.0,
        "is_complete": True,
        "computed_at_ts_us": ts + 65_000_000,
        "replay_run_id": replay_run_id,
    }


def test_sink_live_alerts_cases_idempotency_and_features():
    db = _FakeDB()
    sink = MongoSinkProcessor(db, mode="live", case_merge_minutes=30)

    a1 = _sample_alert()
    assert sink.process_message("alerts.v1", json.dumps(a1)) == "ok"
    # Duplicate Kafka redelivery must NOT double-count alert_count
    assert sink.process_message("alerts.v1", json.dumps(a1)) == "duplicate"
    assert len(db["alerts"].docs) == 1
    assert db["cases"].docs[a1["case_id"]]["alert_count"] == 1

    # Second alert in same case updates max_risk, alert_types, alert_count
    a2 = _sample_alert(
        alert_id="22222222-2222-4222-8222-222222222222",
        alert_type="DUMP_PHASE",
        risk_score=0.95,
        window_start_ts_us=a1["window_start_ts_us"] + 120_000_000,
    )
    assert sink.process_message("alerts.v1", json.dumps(a2)) == "ok"
    case_doc = db["cases"].docs[a1["case_id"]]
    assert case_doc["alert_count"] == 2
    assert case_doc["max_risk"] == 0.95
    assert case_doc["alert_types"] == ["DUMP_PHASE", "PUMP_SUSPECTED"]
    assert case_doc["status"] == "open"

    # Close stale cases after > 30 minutes
    closed = close_stale_cases(
        db["cases"],
        now_ts_us=a2["window_start_ts_us"] + 31 * 60 * US_PER_SECOND,
        case_merge_minutes=30,
    )
    assert closed == 1
    assert db["cases"].docs[a1["case_id"]]["status"] == "closed"

    # Features upsert + UTC datetime field for 7-day TTL index
    f1 = _sample_feature()
    assert sink.process_message("features.symbol_1m.v1", json.dumps(f1)) == "ok"
    stored_f = next(iter(db["symbol_features_recent"].docs.values()))
    assert isinstance(stored_f["computed_at"], datetime)
    assert stored_f["computed_at"].tzinfo == UTC

    # Invalid JSON / schema must not crash
    assert sink.process_message("alerts.v1", "{bad-json") == "invalid"
    assert sink.process_message("alerts.v1", json.dumps({"bad": "schema"})) == "invalid"


def test_sink_replay_isolation():
    db = _FakeDB()
    live_sink = MongoSinkProcessor(db, mode="live")
    replay_sink = MongoSinkProcessor(db, mode="replay")

    # Live ignores replay topics and rejects replay_run_id on live topic
    replay_alert = _sample_alert(replay_run_id="run-42")
    assert live_sink.process_message("replay.alerts.v1", json.dumps(replay_alert)) == "ignored"
    assert live_sink.process_message("alerts.v1", json.dumps(replay_alert)) == "invalid"

    # Replay rejects missing replay_run_id and writes only to alerts_replay
    assert replay_sink.process_message("replay.alerts.v1", json.dumps(_sample_alert())) == "invalid"
    assert replay_sink.process_message("replay.alerts.v1", json.dumps(replay_alert)) == "ok"
    assert replay_sink.process_message("replay.features.symbol_1m.v1", json.dumps(_sample_feature("run-42"))) == "ignored"

    assert len(db["alerts"].docs) == 0
    assert len(db["cases"].docs) == 0
    assert len(db["alerts_replay"].docs) == 1


def test_pure_doc_helpers():
    a = _sample_alert()
    doc = alert_to_mongo_doc(a)
    assert doc["_id"] == a["alert_id"]
    fdoc = feature_to_mongo_doc(_sample_feature())
    assert fdoc["symbol"] == "PEPE-USDT"
    merged = merge_case_doc(None, a, is_new_alert=True)
    assert merged["alert_count"] == 1
