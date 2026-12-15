"""HTTP and WebSocket tests. Skipped automatically when FastAPI/httpx are not installed (run in `make test`)."""

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

import time  # noqa: E402

from fakes import FakeDB  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from starlette.websockets import WebSocketDisconnect  # noqa: E402
from test_repo import MIN, T0, make_alert  # noqa: E402

from cg_serving.api import app, get_repo  # noqa: E402
from cg_serving.repo import Repo  # noqa: E402


def _case(alerts):
    return {
        "_id": f"ABC-USDT:binance:{T0}",
        "case_id": f"ABC-USDT:binance:{T0}",
        "symbol": "ABC-USDT",
        "exchange": "binance",
        "status": "open",
        "first_alert_ts_us": alerts[0]["window_start_ts_us"],
        "last_alert_ts_us": alerts[-1]["window_end_ts_us"],
        "max_risk": 0.9,
        "alert_types": ["PUMP_SUSPECTED"],
        "alert_count": len(alerts),
        "alert_ids": [a["alert_id"] for a in alerts],
    }


@pytest.fixture
def client():
    db = FakeDB()
    alerts = [make_alert(i) for i in range(5)]
    for other in alerts[3:]:  # a different case: GET /cases/{id} returns alerts by case_id
        other["case_id"] = f"ABC-USDT:binance:{T0 + 3 * MIN}"
    db["alerts"].docs = alerts
    db["cases"].docs = [_case(alerts[:3])]
    db["symbol_features_recent"].docs = [
        {
            "_id": f"k{i}",
            "symbol": "ABC-USDT",
            "exchange": "binance",
            "window_seconds": 60,
            "window_start_ts_us": T0 + i * MIN,
            "close": 1.0,
            "computed_at": None,
        }
        for i in range(40)
    ]
    app.dependency_overrides[get_repo] = lambda: Repo(db)
    yield TestClient(app), db
    app.dependency_overrides.clear()


def test_health(client):
    c, _ = client
    assert c.get("/health").json() == {"status": "ok"}


def test_alerts_paginated_and_contract_shaped(client):
    c, _ = client
    first = c.get("/alerts", params={"limit": 2}).json()
    assert len(first["items"]) == 2 and first["next_cursor"]
    assert all("_id" not in item for item in first["items"])
    second = c.get("/alerts", params={"limit": 2, "cursor": first["next_cursor"]}).json()
    assert {i["alert_id"] for i in first["items"]}.isdisjoint(
        {i["alert_id"] for i in second["items"]}
    )


def test_invalid_symbol_is_400(client):
    c, _ = client
    assert c.get("/alerts", params={"symbol": "abc"}).status_code == 400


def test_alert_by_id_and_404(client):
    c, _ = client
    assert c.get("/alerts/alert-002").json()["alert_id"] == "alert-002"
    assert c.get("/alerts/nope").status_code == 404


def test_cases_list_hides_internal_alert_ids(client):
    c, _ = client
    items = c.get("/cases", params={"status": "open"}).json()["items"]
    assert len(items) == 1 and "alert_ids" not in items[0]


def test_case_detail_has_alerts_and_feature_window(client):
    c, _ = client
    body = c.get(f"/cases/ABC-USDT:binance:{T0}").json()
    assert body["case"]["alert_count"] == 3
    assert [a["alert_id"] for a in body["alerts"]] == ["alert-000", "alert-001", "alert-002"]
    # window is first-30min .. last+30min, i.e. all 40 minutes of seeded features fall inside
    assert len(body["features"]) > 0
    assert c.get("/cases/missing").status_code == 404


def test_symbol_features_default_is_newest(client):
    c, _ = client
    items = c.get("/symbols/ABC-USDT/features", params={"exchange": "binance", "limit": 5}).json()[
        "items"
    ]
    assert [i["window_start_ts_us"] for i in items] == sorted(
        i["window_start_ts_us"] for i in items
    )
    assert items[-1]["window_start_ts_us"] == T0 + 39 * MIN


def test_websocket_pushes_new_alerts_only(client):
    c, db = client
    with c.websocket_connect("/ws/alerts?min_risk=0.5") as ws:
        fresh = make_alert(900)
        fresh["_stored_at_ts_us"] = int(time.time() * 1_000_000) + 5_000_000  # after connect
        db["alerts"].docs.append(fresh)
        msg = ws.receive_json()
        assert msg["alert_id"] == "alert-900" and "_id" not in msg


def test_websocket_invalid_filter_closes_with_1008(client):
    c, _ = client
    with (
        pytest.raises(WebSocketDisconnect) as exc,
        c.websocket_connect("/ws/alerts?symbol=bad") as ws,
    ):
        ws.receive_json()
    assert exc.value.code == 1008


def _wallet_sample() -> dict:
    """First line of the contract sample: the same shape R4 writes to Mongo (_id = address)."""
    import json

    from cryptoguard_common.paths import contracts_dir

    line = (contracts_dir() / "samples" / "wallet_risk.valid.jsonl").read_text().splitlines()[0]
    doc = json.loads(line)
    return {"_id": doc["address"], **doc}


def test_wallet_risk_returns_contract_shape_without_id(client):
    c, db = client
    db["wallet_risk"].docs = [_wallet_sample()]
    body = c.get("/wallets/0x7f3a000000000000000000000000000000000001/risk").json()
    assert "_id" not in body
    assert body["address"] == "0x7f3a000000000000000000000000000000000001"
    assert body["hops_to_nearest_bad"] == 1 and body["nearest_bad_source"] == "darklist"


def test_wallet_risk_address_must_be_lowercase_hex(client):
    c, _ = client
    assert c.get("/wallets/0x7F3A000000000000000000000000000000000001/risk").status_code == 400
    assert c.get("/wallets/0x7f3a/risk").status_code == 400


def test_wallet_risk_unknown_address_is_404_not_clean(client):
    c, _ = client
    r = c.get("/wallets/0x" + "a" * 40 + "/risk")
    assert r.status_code == 404
    assert "not a clean verdict" in r.json()["detail"]


def test_wallet_graph_unknown_address_is_404_and_bad_address_400(client):
    c, _ = client
    assert c.get("/wallets/0x" + "a" * 40 + "/graph").status_code == 404
    assert c.get("/wallets/0xNOPE/graph").status_code == 400


def test_wallet_graph_returns_path_from_nearest_bad_wallet(client):
    c, db = client
    bad, mid, addr = "0x" + "1" * 40, "0x" + "2" * 40, "0x" + "3" * 40
    base = {"as_of_date": "2026-11-15", "total_usd": 100.0}
    db["wallet_risk"].docs = [{"_id": addr, "address": addr, "nearest_bad_address": bad, **base}]
    db["wallet_edges"].docs = [
        {"src": mid, "dst": addr, **base},
        {"src": bad, "dst": mid, **base},
    ]
    body = c.get(f"/wallets/{addr}/graph", params={"hops": 2}).json()
    assert body["path"] == [bad, mid, addr]
    assert {n["address"] for n in body["nodes"]} == {bad, mid, addr}
