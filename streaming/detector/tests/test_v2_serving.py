"""DET-07 opt-in handoff of bounded Kafka captures to the R5 bulk sink and API.

Run this module alone with a disposable local MongoDB, the R5 serving/src on
CG_DETECTOR_TEST_R5_SRC and demo._run_once-style exports on CG_DETECTOR_TEST_R5_EXPORTS.
"""

import json
import os
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

import pytest

from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import US_PER_SECOND


def _read_capture(path):
    capture = json.loads(path.read_text(encoding="utf-8"))
    features, alerts, partitions = {}, {}, {}
    for kind in ("features", "alerts"):
        capture[kind].sort(key=lambda item: (item["partition"], item["offset"]))
        for item in capture[kind]:
            row = item["record"]
            if kind == "features":
                assert row["window_seconds"] == 60
                key = row["symbol"], row["exchange"], row["window_start_ts_us"]
                assert partitions.setdefault(key, item["partition"]) == item["partition"]
                features[key] = row  # last revision in Kafka offset order
            else:
                alerts[row["alert_id"]] = row
    run_ids = {r.get("replay_run_id") for r in [*features.values(), *alerts.values()]}
    assert len(run_ids) == 1
    return capture, run_ids.pop(), features, alerts


def _write_capture(db, capture, mode):
    from cg_serving.sink import _write
    from cg_serving.sink_logic import process_message

    for kind in ("features", "alerts"):
        ops = []
        for item in capture[kind]:
            raw = json.dumps(item["record"], allow_nan=False)
            ops.extend(process_message(item["topic"], raw, mode=mode, validate=validate))
        _write(db, ops)


def _compare_api(client, run_id, features, alerts):
    params = {"mode": "replay", "replay_run_id": run_id} if run_id else {}

    def get(path, **extra):
        response = client.get(path, params=params | extra)
        assert response.status_code == 200, response.text
        return response.json()

    assert {a["alert_id"]: a for a in get("/alerts")["items"]} == alerts
    cases = {a["case_id"] for a in alerts.values()}
    assert {c["case_id"] for c in get("/cases")["items"]} == cases
    actual = {}
    for symbol, exchange in {(s, e) for s, e, _ in features}:
        page = get(f"/symbols/{symbol}/features", exchange=exchange, limit=2000)
        for row in page["items"]:
            actual[row["symbol"], row["exchange"], row["window_start_ts_us"]] = row
    assert actual == features
    for case_id in sorted(cases):
        document = get(f"/cases/{case_id}")
        case = document["case"]
        expected = {k: a for k, a in alerts.items() if a["case_id"] == case_id}
        assert case["alert_count"] == len(expected)
        assert {a["alert_id"]: a for a in document["alerts"]} == expected
        margin = 30 * 60 * US_PER_SECOND
        lo = min(a["window_start_ts_us"] for a in expected.values()) - margin
        hi = max(a["window_end_ts_us"] for a in expected.values()) + margin
        candles = [
            row
            for (s, e, t), row in sorted(features.items())
            if (s, e) == (case["symbol"], case["exchange"]) and lo <= t <= hi
        ]
        assert document["features"] == candles
        print(run_id or "live", case_id, "candles", len(candles), "context", "context" in document)
    return cases


@pytest.mark.integration
def test_replay_handoff_and_live_redelivery(monkeypatch):
    uri = os.getenv("CG_DETECTOR_TEST_MONGO_URL")
    source = os.getenv("CG_DETECTOR_TEST_R5_SRC")
    exports = os.getenv("CG_DETECTOR_TEST_R5_EXPORTS")
    if not (uri and source and exports):
        pytest.skip("Needs R5 source, Kafka exports and disposable local MongoDB")
    target = urlsplit(uri)
    assert target.scheme == "mongodb" and target.hostname in {"127.0.0.1", "localhost", "::1"}
    monkeypatch.syspath_prepend(source)
    from fastapi.testclient import TestClient
    from pymongo import MongoClient

    from cg_serving import api, mongo_schema
    from cg_serving.repo import Repo

    assert Path(api.__file__).resolve().is_relative_to(Path(source).resolve())
    with MongoClient(uri, directConnection=True, serverSelectionTimeoutMS=3000) as mongo:
        db = mongo["r3_handoff_" + uuid4().hex]

        def repo(mode: str = "live", replay_run_id: str | None = None):
            return Repo(db, mode=mode, run_id=replay_run_id)

        monkeypatch.setitem(api.app.dependency_overrides, api.get_repo, repo)
        try:
            mongo_schema.apply(db)
            batches = {}
            for name in ("live", "GVT-1", "GVT-2", "GTO-1"):
                capture, run, features, alerts = _read_capture(Path(exports) / f"{name}.json")
                assert (name == "live") == (run is None)
                assert run not in batches
                batches[run] = (features, alerts)
                _write_capture(db, capture, "replay" if run else "live")
                if run is None:
                    original = capture["alerts"][0]
            assert [len(f) for f, _ in batches.values()] == [8, 1962, 1962, 662]
            assert [len(a) for _, a in batches.values()] == [4, 4, 4, 0]
            with TestClient(api.app) as client:
                cases = [_compare_api(client, run, *rows) for run, rows in batches.items()]
                assert cases[1] == cases[2] and len(cases[1]) == 2
                # Re-sending the same UUID must leave the alert and case counts unchanged.
                _write_capture(db, {"features": [], "alerts": [original]}, "live")
                _compare_api(client, None, *batches[None])
                # Recomputing after recovery may produce a fresh UUID for one decision.
                fresh = original["record"] | {"alert_id": str(uuid4())}
                _write_capture(
                    db, {"features": [], "alerts": [original | {"record": fresh}]}, "live"
                )
                live_features, live_alerts = batches[None]
                duplicates = db.alerts.count_documents({}) - len(live_alerts)
                print("Live duplicates after a fresh UUID:", duplicates)
                assert duplicates in (0, 1)
                expected = live_alerts | ({fresh["alert_id"]: fresh} if duplicates else {})
                _compare_api(client, None, live_features, expected)
                assert db.alerts_replay.count_documents({}) == 8
                assert db.cases_replay.count_documents({}) == 4
                assert db.symbol_features_replay.count_documents({}) == 4586
        finally:
            mongo.drop_database(db.name)
