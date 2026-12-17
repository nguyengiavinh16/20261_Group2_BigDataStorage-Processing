"""MLS-08 → saved replay → API; contract validation and run isolation."""

import json
from dataclasses import dataclass

import pytest

mongomock = pytest.importorskip("mongomock")
from fastapi.testclient import TestClient  # noqa: E402

from cg_serving.api import app, get_repo  # noqa: E402
from cg_serving.model_replay import (  # noqa: E402
    ModelBundle,
    build_predictions,
    score_replay,
    select_records,
    store_model_results,
)
from cg_serving.repo import Repo  # noqa: E402
from cg_serving.sink import MongoSinkProcessor  # noqa: E402
from cryptoguard_common.contracts import validate  # noqa: E402
from cryptoguard_common.paths import contracts_dir  # noqa: E402


def feature(run="run-a", offset=0):
    path = contracts_dir() / "samples/symbol_features_1m.valid.jsonl"
    row = json.loads(path.read_text().splitlines()[0])
    row["replay_run_id"] = run
    row["window_start_ts_us"] += offset
    row["window_end_ts_us"] += offset
    validate(row, "symbol_features_1m.v1")
    return row


def predictions(rows):
    return build_predictions(
        rows,
        [0.8] * len(rows),
        [-0.3] * len(rows),
        model_version="test-model/4",
        xgb_threshold=0.5,
        forest_threshold=-0.4,
        evaluation_mode="single_day_demo",
    )


def test_predictions_use_saved_thresholds_and_validate_alert_contract():
    rows = [feature(), feature(offset=60_000_000)]
    scores, alerts = predictions(rows)
    assert len(scores) == len(alerts) == 2
    assert all(s["isolation_forest_high"] for s in scores)  # signed anomaly scores
    for alert in alerts:
        validate(alert, "alert.v1")
        assert alert["model_version"] == "test-model/4"
        assert alert["reasons"][0]["code"] == "MODEL_SCORE_HIGH"
        assert alert["reasons"][0]["threshold"] == 0.5
        assert alert["evidence"]["ml_evaluation_scope"] == "in_sample_diagnostic"
    _, no_alerts = build_predictions(
        [feature()],
        [0.2],
        [-0.3],
        model_version="test/1",
        xgb_threshold=0.5,
        forest_threshold=-0.4,
        evaluation_mode="event_time_holdout",
    )
    assert no_alerts == []


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -0.01, 1.01])
def test_invalid_model_output_is_rejected(value):
    with pytest.raises(ValueError):
        build_predictions(
            [feature()],
            [value],
            [0.1],
            model_version="m/1",
            xgb_threshold=0.5,
            forest_threshold=0.3,
            evaluation_mode="event_time_holdout",
        )


def test_model_requires_replay_and_selects_only_its_cohort():
    from cryptoguard_common.timeutil import us_to_iso

    row = feature()
    report = {
        "training_symbols": [row["symbol"]],
        "exchange": row["exchange"],
        "evaluation_mode": "single_day_demo",
        "event_date_utc": us_to_iso(row["window_start_ts_us"])[:10],
    }
    assert select_records(
        [
            row,
            feature(offset=86_400_000_000),
            row | {"symbol": "OTHER-USDT"},
            row | {"exchange": "okx"},
            row | {"is_complete": False},
        ],
        report,
    ) == [row]
    with pytest.raises(ValueError, match="replay_run_id"):
        predictions([row | {"replay_run_id": None}])


@pytest.fixture
def context():
    db = mongomock.MongoClient().model_dashboard

    def repo(mode="live", replay_run_id=None):
        from fastapi import HTTPException

        try:
            return Repo(db, mode=mode, run_id=replay_run_id)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc

    app.dependency_overrides[get_repo] = repo
    yield TestClient(app), db
    app.dependency_overrides.clear()


def test_model_scores_are_scoped_sorted_limited_and_clear_stale_results(context):
    client, db = context
    rows = [feature(offset=i * 60_000_000) for i in range(4)]
    scores, alerts = predictions(rows)
    metadata = {"status": "ready", "model_version": "test-model/4", "scored_windows": 4}
    store_model_results(db, "run-a", scores, metadata)
    other, _ = predictions([feature("run-b")])
    store_model_results(db, "run-b", other, metadata)
    for row in rows:
        MongoSinkProcessor(db, mode="replay").process_message(
            "replay.features.symbol_1m.v1", json.dumps(row)
        )
    for alert in alerts:
        MongoSinkProcessor(db, mode="replay").process_message("replay.alerts.v1", json.dumps(alert))
    params = {
        "mode": "replay",
        "replay_run_id": "run-a",
        "symbol": rows[0]["symbol"],
        "exchange": rows[0]["exchange"],
        "limit": 2,
    }
    body = client.get("/model/scores", params=params).json()
    assert body["truncated"] is True
    assert [s["window_start_ts_us"] for s in body["items"]] == [
        r["window_start_ts_us"] for r in rows[-2:]
    ]
    assert all(s["replay_run_id"] == "run-a" and "_id" not in s for s in body["items"])
    assert client.get("/model/summary", params=params).json()["replay_run_id"] == "run-a"
    assert client.get("/model/summary").json()["status"] == "unavailable"
    assert client.get("/model/scores", params={"symbol": rows[0]["symbol"]}).json()["items"] == []
    assert client.get("/model/summary?mode=replay").status_code == 400
    assert client.get("/model/scores", params=params | {"symbol": "bad"}).status_code == 400
    assert (
        client.get("/model/scores", params=params | {"from_ts_us": 2, "to_ts_us": 1}).status_code
        == 400
    )
    assert client.get("/alerts").json()["items"] == []
    for alert in client.get("/alerts", params=params).json()["items"]:
        validate(alert, "alert.v1")
    store_model_results(db, "run-a", scores[:1], metadata | {"scored_windows": 1})
    assert db.model_scores_replay.count_documents({"replay_run_id": "run-a"}) == 1
    assert db.model_scores_replay.count_documents({"replay_run_id": "run-b"}) == 1
    with pytest.raises(ValueError, match="selected replay"):
        store_model_results(db, "run-a", other, metadata)
    assert db.model_scores_replay.count_documents({"replay_run_id": "run-a"}) == 1


def test_score_replay_keeps_training_provenance(monkeypatch):
    pytest.importorskip("pandas")
    from cg_ml.training import models

    @dataclass
    class Score:
        probability: float

    class Scorer:
        model_version = "test-model/4"
        threshold = 0.5

        def score_many(self, records):
            return [Score(0.8) for _ in records]

    monkeypatch.setattr(models, "score_isolation_forest", lambda model, rows: [-0.3] * len(rows))
    row = feature()
    report = {
        "training_symbols": [row["symbol"]],
        "exchange": row["exchange"],
        "results": {"isolation_forest": {"threshold": -0.4}},
        "replay_run_id": "training-source",
        "splits": {"test": {"rows": 1, "events": []}},
    }
    scores, alerts, metadata = score_replay(
        [row], ModelBundle(Scorer(), object(), report, "mlflow-run")
    )
    assert len(scores) == len(alerts) == 1
    assert metadata["training_source_run_id"] == "training-source"
    assert metadata["training_run_id"] == "mlflow-run"
    assert metadata["splits"] == report["splits"]
    validate(alerts[0], "alert.v1")


def test_mongo_publication_rejects_truncation_and_keeps_live_alerts(context, monkeypatch):
    from cg_serving import model_replay

    _, db = context
    rows = [feature(offset=i * 60_000_000) for i in range(2)]
    for row in rows:
        MongoSinkProcessor(db, mode="replay").process_message(
            "replay.features.symbol_1m.v1", json.dumps(row)
        )
    db.alerts.insert_one({"_id": "live-marker"})
    db.model_runs.insert_one({"_id": "run-a", "status": "old"})
    with pytest.raises(ValueError, match="exceeds"):
        model_replay.publish_replay_scores(db, "run-a", None, max_windows=1)
    assert db.model_runs.find_one({"_id": "run-a"})["status"] == "old"

    def fake_score(records, bundle):
        for record in records:
            validate(record, "symbol_features_1m.v1")
        scores, alerts = predictions(records)
        return scores, alerts, {"status": "ready", "model_version": "test-model/4"}

    monkeypatch.setattr(model_replay, "score_replay", fake_score)
    for _ in range(2):
        model_replay.publish_replay_scores(db, "run-a", None, max_windows=2)
    assert db.model_scores_replay.count_documents({}) == 2
    assert db.alerts.find_one()["_id"] == "live-marker"
    assert db.alerts_replay.count_documents({}) == 0  # R3 alerts remain owned by the detector
