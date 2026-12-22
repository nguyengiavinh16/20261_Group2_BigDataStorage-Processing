"""Worker outcomes survive Job exit and are exposed separately from replay/live alerts."""

import mongomock
from fastapi.testclient import TestClient

from cg_serving.api import app, get_repo
from cg_serving.repo import Repo


def test_persisted_retraining_outcomes_have_reasons_and_bounded_metrics():
    db = mongomock.MongoClient().test
    db.retraining_runs.insert_one(
        {
            "_id": "snapshot-worker",
            "status": "SKIPPED",
            "phase": "readiness",
            "reasons": ["too_few_test_events"],
            "started_at_ts_us": 1000000,
            "finished_at_ts_us": 3000000,
            "updated_at_ts_us": 3000000,
            "report": {"large_artifact": "not in list response"},
        }
    )
    app.dependency_overrides[get_repo] = lambda: Repo(db)
    try:
        with TestClient(app) as client:
            row = client.get("/retraining/runs?limit=1").json()["items"][0]
            assert row["status"] == "SKIPPED" and row["reasons"] == ["too_few_test_events"]
            assert "report" not in row
            metrics = client.get("/metrics").text
            assert 'reason="too_few_test_events"' in metrics
            assert (
                'cg_retraining_duration_seconds{run_key="snapshot-worker",status="SKIPPED"} 2.0'
                in metrics
            )
            assert client.get("/alerts").json()["items"] == []
    finally:
        app.dependency_overrides.clear()
