"""Integration (team/05 §9): seed -> sink -> API returns the right number of alerts.

Needs the local cluster: `make up && make up-serving`. Excluded from `make test` by the
`integration` marker (pyproject addopts). Run with: pytest -m integration serving/tests
Uses its own database so it never touches cryptoguard data.
"""

import json
import uuid

import pytest

pytestmark = pytest.mark.integration


def test_seed_sink_api_counts_match():
    pymongo = pytest.importorskip("pymongo")
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    from cg_serving.api import app, get_repo
    from cg_serving.repo import Repo
    from cg_serving.sink_logic import process_message
    from cryptoguard_common.config import load_config
    from cryptoguard_common.contracts import validate
    from cryptoguard_common.paths import contracts_dir

    cfg = load_config()
    client = pymongo.MongoClient(cfg["mongo"]["uri"], serverSelectionTimeoutMS=2000)
    try:
        client.admin.command("ping")
    except Exception:
        pytest.skip("MongoDB not reachable (run make up-serving)")
    db = client[f"cg_it_{uuid.uuid4().hex[:8]}"]
    try:
        lines = (contracts_dir() / "samples" / "alert.valid.jsonl").read_text().splitlines()
        alerts = [json.loads(x) for x in lines if x.strip()]
        for alert in alerts:
            ops = process_message("alerts.v1", json.dumps(alert), mode="live", validate=validate)
            for op in ops:
                if op.collection == "alerts":
                    db["alerts"].replace_one(op.filter, op.payload, upsert=True)
                else:
                    db["cases"].update_one(op.filter, op.payload, upsert=True)
        app.dependency_overrides[get_repo] = lambda: Repo(db)
        body = TestClient(app).get("/alerts", params={"limit": 500}).json()
        assert len(body["items"]) == len(alerts)
        assert all("_id" not in item for item in body["items"])
    finally:
        app.dependency_overrides.clear()
        client.drop_database(db.name)
