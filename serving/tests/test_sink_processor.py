"""MongoSinkProcessor: the offline/demo path through the same mapping rules as the Kafka sink."""

import json

from cg_serving.sink import MongoSinkProcessor
from cryptoguard_common.paths import contracts_dir


def _sample(stem: str) -> dict:
    line = (contracts_dir() / "samples" / f"{stem}.valid.jsonl").read_text().splitlines()[0]
    return json.loads(line)


class Collection:
    """Same surface as the offline demo's in-memory Mongo: find_one + replace_one only."""

    def __init__(self):
        self.docs: dict = {}

    def find_one(self, query):
        return self.docs.get(query["_id"])

    def replace_one(self, query, doc, upsert=False):
        self.docs[doc.get("_id") or query["_id"]] = dict(doc)


class DB(dict):
    def __getitem__(self, name):
        if name not in self:
            self[name] = Collection()
        return super().__getitem__(name)


def _ok(record, schema):
    from cryptoguard_common.contracts import validate

    validate(record, schema)


def test_live_alert_ok_then_duplicate_and_case_is_not_double_counted():
    db, alert = DB(), _sample("alert")
    sink = MongoSinkProcessor(db, mode="live", validate=_ok)
    assert sink.process_message("alerts.v1", json.dumps(alert)) == "ok"
    assert sink.process_message("alerts.v1", json.dumps(alert)) == "duplicate"
    assert len(db["alerts"].docs) == 1 and len(db["cases"].docs) == 1
    assert db["cases"].docs[alert["case_id"]]["alert_count"] == 1
    assert db["alerts"].docs[alert["alert_id"]]["_id"] == alert["alert_id"]


def test_features_are_stored_once_per_window():
    db, feat = DB(), _sample("symbol_features_1m")
    sink = MongoSinkProcessor(db, mode="live", validate=_ok)
    assert sink.process_message("features.symbol_1m.v1", json.dumps(feat)) == "ok"
    assert sink.process_message("features.symbol_1m.v1", json.dumps(feat)) == "duplicate"
    assert len(db["symbol_features_recent"].docs) == 1


def test_replay_goes_to_alerts_replay_and_never_to_alerts_or_cases():
    db = DB()
    sink = MongoSinkProcessor(db, mode="replay", validate=_ok)
    replay = _sample("alert") | {"replay_run_id": "run-1"}
    assert sink.process_message("replay.alerts.v1", json.dumps(replay)) == "ok"
    assert len(db["alerts_replay"].docs) == 1
    assert "alerts" not in db and "cases" not in db


def test_invalid_messages_return_invalid_and_write_nothing():
    db = DB()
    sink = MongoSinkProcessor(db, mode="live", validate=_ok)
    assert sink.process_message("alerts.v1", "{not json") == "invalid"
    live_in_replay = MongoSinkProcessor(db, mode="replay", validate=_ok)
    assert (
        live_in_replay.process_message("replay.alerts.v1", json.dumps(_sample("alert")))
        == "invalid"
    )
    assert not any(c.docs for c in db.values())


def test_real_contract_validation_rejects_a_broken_alert():
    db, alert = DB(), _sample("alert")
    alert["risk_score"] = 7  # alert.v1: 0..1
    assert (
        MongoSinkProcessor(db, mode="live").process_message("alerts.v1", json.dumps(alert))
        == "invalid"
    )
