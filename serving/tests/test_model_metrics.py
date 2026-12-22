"""Grafana uses stored report values, preserves unknowns and isolates replay runs."""

import importlib.util
import json
import re
from pathlib import Path

import mongomock
import pytest
from fastapi.testclient import TestClient
from prometheus_client.parser import text_string_to_metric_families
from pymongo.errors import ConnectionFailure

from cg_serving.api import app, get_repo
from cg_serving.metrics import collect_metrics, model_snapshot_metrics, retraining_metrics
from cg_serving.repo import Repo
from cg_serving.settings import settings


def samples(payload):
    return [
        sample
        for family in text_string_to_metric_families(payload.decode())
        for sample in family.samples
    ]


def saved_run(run="run-a"):
    return {
        "_id": run,
        "replay_run_id": run,
        "status": "ready",
        "model_version": "cg-pump-model/2",
        "training_run_id": "mlflow-a",
        "evaluation_mode": "single_day_demo",
        "conclusive": False,
        "scored_windows": 100,
        "xgboost_alerts": 0,
        "isolation_forest_high_windows": 3,
        "xgboost_threshold": 0.8,
        "isolation_forest_threshold": -0.3,
        "training_metrics": {
            "xgboost": {
                "recall": 0,
                "precision": None,
                "pr_auc": float("nan"),
                "median_lead_s": -15,
                "n_events": 1,
                "evaluation_scope": "in_sample_diagnostic",
            }
        },
        "feature_importance": {"volume_z": 3, "price_change_pct": 1, "invalid": float("inf")},
        "splits": {"diagnostic": {"rows": 30}},
        "evaluation_params": {"before_minutes": 10},
        "warnings": ["one event only"],
    }


def test_export_keeps_zero_signed_scores_and_evaluation_scope_but_omits_unknowns():
    data = samples(model_snapshot_metrics([saved_run()], max_runs=10, max_features=20))
    training = [s for s in data if s.name == "cg_model_training_metric"]
    assert {(s.labels["metric"], s.value) for s in training} == {
        ("recall", 0),
        ("median_lead_s", -15),
        ("n_events", 1),
    }
    assert all(s.labels["scope"] == "in_sample_diagnostic" for s in training)
    assert next(s.value for s in data if s.name == "cg_model_evaluation_conclusive") == 0
    assert (
        next(
            s.value
            for s in data
            if s.name == "cg_model_threshold" and s.labels["model"] == "isolation_forest"
        )
        == -0.3
    )
    assert (
        next(
            s.value
            for s in data
            if s.name == "cg_model_high_windows" and s.labels["model"] == "xgboost"
        )
        == 0
    )
    assert all(s.labels.get("feature") != "invalid" for s in data)


def test_catalog_is_bounded_and_deleted_run_does_not_leave_stale_series():
    payload = model_snapshot_metrics([saved_run(), saved_run("run-b")], max_runs=1, max_features=1)
    data = samples(payload)
    assert next(s.value for s in data if s.name == "cg_model_catalog_truncated") == 1
    assert {s.labels["replay_run_id"] for s in data if "replay_run_id" in s.labels} == {"run-a"}
    assert len([s for s in data if s.name == "cg_model_feature_importance"]) == 1
    empty = samples(model_snapshot_metrics([], max_runs=1, max_features=1))
    assert not any(s.name == "cg_model_run_info" for s in empty)


def test_metrics_endpoint_reads_catalog_without_leaking_replay_into_live_alerts():
    db = mongomock.MongoClient().test
    for run in ("run-a", "run-b"):
        db.model_runs.insert_one(saved_run(run))
    app.dependency_overrides[get_repo] = lambda: Repo(db)
    try:
        with TestClient(app) as client:
            response = client.get("/metrics")
            assert response.status_code == 200
            data = samples(response.content)
            assert {s.labels["replay_run_id"] for s in data if s.name == "cg_model_run_info"} == {
                "run-a",
                "run-b",
            }
            assert client.get("/alerts").json()["items"] == []
            assert client.get("/model/summary").json()["status"] == "unavailable"
            settings = client.get("/settings").json()
            assert "/d/cryptoguard-r5-model/" in settings["model_grafana_url"]
            # The R3/R5 handoff preserves the model page alongside the Grafana link.
            assert 'data-nav="model"' in client.get("/ui/index.html").text
    finally:
        app.dependency_overrides.clear()


@pytest.mark.parametrize("failed_query", ["market_rows", "model_runs", "retraining_runs"])
def test_one_failed_snapshot_query_preserves_service_and_other_snapshots(monkeypatch, failed_query):
    repo = Repo(mongomock.MongoClient().test)
    repo.db.model_runs.insert_one(saved_run())

    def unavailable(*args):
        raise ConnectionFailure("snapshot source unavailable")

    monkeypatch.setattr(repo, failed_query, unavailable)
    names = {sample.name for sample in samples(collect_metrics(repo, settings()))}
    assert "cg_ws_clients" in names
    assert ("cg_model_run_info" in names) == (failed_query != "model_runs")
    assert ("cg_retraining_catalog_truncated" in names) == (failed_query != "retraining_runs")


def test_grafana_panels_reference_exported_metrics_and_scoped_instant_values():
    path = Path(__file__).parents[1] / "grafana/build_model_dashboard.py"
    spec = importlib.util.spec_from_file_location("model_dashboard", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    dashboard = module.build_dashboard({"mlflow": {"tracking_uri": "http://example.test"}})
    exported = {
        s.name for s in samples(model_snapshot_metrics([saved_run()], max_runs=10, max_features=20))
    }
    exported.update(
        s.name
        for s in samples(
            retraining_metrics(
                [
                    {
                        "_id": "worker",
                        "status": "SKIPPED",
                        "finished_at_ts_us": 2,
                        "started_at_ts_us": 1,
                    }
                ],
                10,
            )
        )
    )
    for panel in dashboard["panels"]:
        for target in panel["targets"]:
            assert target["instant"] is True and target["range"] is False
            metric = re.search(r"cg_[a-z_0-9]+", target["expr"])[0]
            assert metric in exported
            if metric.startswith("cg_model_") and metric != "cg_model_catalog_truncated":
                assert "${run:regex}" in target["expr"]
    assert dashboard["links"][0]["url"] == "http://example.test"
    artifact = json.loads(path.with_name("cryptoguard-models.json").read_text())
    assert artifact["uid"] == dashboard["uid"]
