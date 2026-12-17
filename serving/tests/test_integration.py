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
    from cg_serving.sink import _write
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
        messages = [json.dumps(a) for a in alerts]
        # the real write path (bulk replace + pipeline update), not a hand-rolled copy of it
        for _ in range(2):  # second pass simulates Kafka redelivering the same batch
            ops = []
            for raw in messages:
                ops.extend(process_message("alerts.v1", raw, mode="live", validate=validate))
            _write(db, ops)
        app.dependency_overrides[get_repo] = lambda: Repo(db)
        body = TestClient(app).get("/alerts", params={"limit": 500}).json()
        assert len(body["items"]) == len(alerts)  # redelivery did not duplicate anything
        assert all("_id" not in item for item in body["items"])
        for case_id in {a["case_id"] for a in alerts}:
            case = db["cases"].find_one({"_id": case_id})
            expected = len({a["alert_id"] for a in alerts if a["case_id"] == case_id})
            assert case["alert_count"] == expected  # set size, not an increment
            assert case["status"] == "open"
    finally:
        app.dependency_overrides.clear()
        client.drop_database(db.name)
