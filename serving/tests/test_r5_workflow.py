"""Regressions for replay isolation, arrival-order WS delivery, O5/O7 and dashboard assets."""

import json
from pathlib import Path

import pytest

pytest.importorskip("mongomock")
import mongomock  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from cg_serving.api import app, get_repo  # noqa: E402
from cg_serving.repo import Repo  # noqa: E402
from cg_serving.sink import MongoSinkProcessor  # noqa: E402
from cryptoguard_common.contracts import validate  # noqa: E402
from cryptoguard_common.paths import contracts_dir  # noqa: E402
from cryptoguard_common.timeutil import now_us  # noqa: E402


def sample(name):
    return json.loads((contracts_dir() / f"samples/{name}.valid.jsonl").read_text().splitlines()[0])


@pytest.fixture
def context():
    db = mongomock.MongoClient().r5_test

    def repo(mode: str = "live", replay_run_id: str | None = None):
        return Repo(db, mode=mode, run_id=replay_run_id)

    app.dependency_overrides[get_repo] = repo
    yield TestClient(app), db
    app.dependency_overrides.clear()


def test_two_replay_runs_have_separate_cases_features_and_live_view(context):
    client, db = context
    sink = MongoSinkProcessor(db, mode="replay")
    for i, run in enumerate(("run-a", "run-b")):
        alert = sample("alert") | {
            "replay_run_id": run,
            "alert_id": f"{i:08d}-0000-4000-8000-000000000000",
        }
        feat = sample("symbol_features_1m") | {"replay_run_id": run}
        for _ in range(2):
            assert sink.process_message("replay.alerts.v1", json.dumps(alert)) != "invalid"
            assert (
                sink.process_message("replay.features.symbol_1m.v1", json.dumps(feat)) != "invalid"
            )
        params = {"mode": "replay", "replay_run_id": run}
        response = client.get("/cases/" + alert["case_id"], params=params)
        assert response.status_code == 200
        assert response.json()["case"]["case_id"] == alert["case_id"]
        assert response.json()["case"]["alert_count"] == 1
        for doc in client.get("/alerts", params=params).json()["items"]:
            assert doc["replay_run_id"] == run
            validate(doc, "alert.v1")
    assert db.cases_replay.count_documents({}) == 2
    assert db.symbol_features_replay.count_documents({}) == 2
    from datetime import datetime, timezone

    stored = db.symbol_features_replay.find_one()
    age_s = (
        datetime.now(timezone.utc) - stored["computed_at"].replace(tzinfo=timezone.utc)
    ).total_seconds()
    assert age_s < 10  # old event timestamps must not expire replay charts immediately
    validate(
        {k: v for k, v in stored.items() if k not in {"_id", "computed_at"}},
        "symbol_features_1m.v1",
    )
    assert client.get("/alerts").json()["items"] == []
    assert client.get("/cases").json()["items"] == []


def test_websocket_delivers_old_detector_timestamps_and_more_than_one_batch(context, monkeypatch):
    from cg_serving import api

    monkeypatch.setattr(api, "settings", lambda: {"feed_batch": 2, "poll_seconds": 0.01})
    client, db = context
    with client.websocket_connect("/ws/alerts?severity=high") as ws:
        # Same Mongo timestamp for a batch: tuple pagination must still deliver all five.
        ts = now_us() + 1_000_000
        for i in range(5):
            alert = sample("alert") | {
                "alert_id": f"{i:08d}-0000-4000-8000-000000000000",
                "severity": "high",
            }
            db.alerts.insert_one({**alert, "_id": alert["alert_id"], "_stored_at_ts_us": ts})
        messages = [ws.receive_json() for _ in range(5)]
        assert len({m["alert_id"] for m in messages}) == 5
        for message in messages:
            validate(message, "alert.v1")


def test_market_quality_metrics_and_assets(context):
    client, db = context
    feat = sample("symbol_features_1m")
    MongoSinkProcessor(db, mode="live").process_message("features.symbol_1m.v1", json.dumps(feat))
    db.data_quality_daily.insert_one(
        {
            "dt": "2026-12-07",
            "source": "binance_vision",
            "records_in": 10,
            "records_valid": 9,
            "schema_errors": 1,
        }
    )
    market = client.get("/market/summary").json()
    assert market["top_symbols"][0]["volume_z"] == feat["volume_z"]
    assert client.get("/data-quality?source=absent").json()["items"] == []
    assert client.get("/data-quality?from_date=2026-12-08&to_date=2026-12-01").status_code == 400
    assert "cg_market_volume_z_hourly" in client.get("/metrics").text
    assert "cg_data_quality_records" in client.get("/metrics").text
    root = Path(__file__).parents[1] / "dashboard"
    # Every static JS import resolves, including the transport that was absent originally.
    import re

    for path in root.glob("*.js"):
        for module in re.findall(r'from\s+["\'](\./[^"\']+)["\']', path.read_text()):
            assert (path.parent / module).is_file(), (path.name, module)
    assert client.get("/ui/api.js").status_code == 200


def test_case_cursor_preserves_equal_risk_values(context):
    client, db = context
    for i in range(7):
        db.cases.insert_one(
            {"_id": str(i), "case_id": str(i), "status": "open", "max_risk": 0.8123456789}
        )
    seen, cursor = [], None
    while True:
        params = {"status": "open", "limit": 2}
        if cursor:
            params["cursor"] = cursor
        page = client.get("/cases", params=params).json()
        seen.extend(r["case_id"] for r in page["items"])
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert seen == list(reversed([str(i) for i in range(7)]))
