"""GET /models/pump: the registered pump model behind an alias, as the detector loads it (MLS-08/DET-11)."""

import json
from urllib.parse import parse_qs, urlsplit

import pytest

from cg_serving import model_registry as mr

URI = "http://mlflow:5000"
DECISION = {
    "config": "xgboost_context",
    "features": ["a"],
    "threshold": 0.94,
    "cooldown_minutes": 60,
}
COMPARISON = {"best": "xgboost_context", "gate": {"passed": True, "reasons": []}, "results": {}}


def registry(files=("comparison.json", "decision.json"), newer=False):
    calls = []

    def fetch(url: str, body=None) -> bytes:
        calls.append(url)
        parts = urlsplit(url)
        q = {k: v[0] for k, v in parse_qs(parts.query).items()}
        path = parts.path.removeprefix("/api/2.0/mlflow/")
        if path == "experiments/get-by-name":
            if not newer:
                raise OSError("404")
            body = {"experiment": {"experiment_id": "7"}}
        elif path == "runs/search":
            assert body["experiment_ids"] == ["7"] and "model_version = '3'" in body["filter"]
            body = {"runs": [{"info": {"run_id": "r9"}}]}
        elif path == "registered-models/alias":
            assert q == {"name": "cg-pump-model-gold", "alias": "champion"}
            body = {
                "model_version": {
                    "version": "3",
                    "run_id": "r1",
                    "creation_timestamp": 1_798_000_000_000,
                    "description": "best",
                    "tags": [{"key": "candidate", "value": "xgboost_context"}],
                }
            }
        elif path == "registered-models/get":
            body = {
                "registered_model": {
                    "aliases": [
                        {"alias": "champion", "version": "3"},
                        {"alias": "challenger", "version": "4"},
                    ]
                }
            }
        elif path == "artifacts/list":
            assert q["run_id"] == ("r9" if newer else "r1")
            body = {"files": [{"path": p} for p in files]}
        elif parts.path == "/get-artifact":
            assert q["run_uuid"] == ("r9" if newer else "r1")
            body = {"decision.json": DECISION, "comparison.json": COMPARISON}[q["path"]]
        else:
            raise AssertionError(url)
        return json.dumps(body).encode()

    return fetch, calls


def test_reads_version_aliases_and_artifacts():
    fetch, _ = registry()
    doc = mr.pump_model(URI + "/", "cg-pump-model-gold", "champion", fetch)
    assert doc["status"] == "ready" and doc["model_version"] == "cg-pump-model-gold/3"
    assert doc["aliases"] == {"champion": "3", "challenger": "4"}
    assert doc["decision"] == DECISION and doc["comparison"] == COMPARISON
    assert doc["created_ts_us"] == 1_798_000_000_000_000 and doc["tags"] == {
        "candidate": "xgboost_context"
    }


def test_missing_artifacts_are_null():
    fetch, calls = registry(files=())
    doc = mr.pump_model(URI, "cg-pump-model-gold", "champion", fetch)
    assert doc["decision"] is None and doc["comparison"] is None
    assert not any("get-artifact" in c for c in calls)


def test_cache_and_unavailable():
    clock, loads = [0.0], []

    def loader(name, alias):
        loads.append(alias)
        if alias == "broken":
            raise ConnectionError("down")
        return {"status": "ready"}

    cache = mr.CachedPumpModel(loader, ttl_s=60, clock=lambda: clock[0])
    assert cache.get("m", "champion") == {"status": "ready"}
    clock[0] = 30
    cache.get("m", "champion")
    assert loads == ["champion"]
    clock[0] = 61
    cache.get("m", "champion")
    assert loads == ["champion", "champion"]
    bad = cache.get("m", "broken")
    assert bad["status"] == "unavailable" and "ConnectionError" in bad["message"]


def test_route_validates_alias_and_reports_unavailable(monkeypatch):
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    from cg_serving import api

    fetch, _ = registry()
    cache = mr.CachedPumpModel(lambda name, alias: mr.pump_model(URI, name, alias, fetch))
    monkeypatch.setattr(api, "_pump_models", lambda: cache)
    client = TestClient(api.app)
    ok = client.get("/models/pump").json()
    assert ok["version"] == "3" and ok["decision"]["threshold"] == 0.94
    assert client.get("/models/pump", params={"alias": "Champion!"}).status_code == 422
    down = mr.CachedPumpModel(lambda name, alias: (_ for _ in ()).throw(OSError("no route")))
    monkeypatch.setattr(api, "_pump_models", lambda: down)
    assert client.get("/models/pump").json()["status"] == "unavailable"


def test_prefers_the_newest_compare_run_of_the_version():
    fetch, _ = registry(newer=True)
    doc = mr.pump_model(URI, "cg-pump-model-gold", "champion", fetch)
    assert (
        doc["run_id"] == "r9" and doc["registered_run_id"] == "r1" and doc["decision"] == DECISION
    )
