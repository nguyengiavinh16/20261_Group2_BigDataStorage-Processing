import pytest

T0 = 1_794_812_400_000_000


class _FakeRepo:
    def __init__(self) -> None:
        self.case_status = "open"

    def check_health(self):
        return {
            "mongo": {"ok": True, "detail": "fake"},
            "redis": {"ok": True, "detail": "fake"},
            "current_model": "models:/pump_detector/1",
        }

    def list_alerts(self, symbol=None, **_kw):
        items = [
            {
                "alert_id": "00000000-0000-0000-0000-000000000001",
                "case_id": f"PEPE-USDT:binance:{T0}",
                "alert_type": "PUMP_SUSPECTED",
                "symbol": "PEPE-USDT",
                "exchange": "binance",
                "window_start_ts_us": T0,
                "window_end_ts_us": T0 + 60_000_000,
                "detected_at_ts_us": T0 + 65_000_000,
                "risk_score": 0.93,
                "severity": "critical",
                "reasons": [{"code": "VOLUME_Z_HIGH", "value": 14.2, "threshold": 5.0}],
                "evidence": {"volume_z": 14.2, "price_change_pct": 64.0},
                "rule_version": "pump-v1",
                "model_version": "pump_detector/1",
                "replay_run_id": None,
            }
        ]
        if symbol:
            items = [x for x in items if symbol.upper() in x["symbol"].upper()]
        return items

    def get_alert(self, alert_id):
        return self.list_alerts()[0] if alert_id == "00000000-0000-0000-0000-000000000001" else None

    def list_cases(self, status=None, **_kw):
        c = {
            "case_id": f"PEPE-USDT:binance:{T0}",
            "symbol": "PEPE-USDT",
            "exchange": "binance",
            "status": self.case_status,
            "first_alert_ts_us": T0 + 65_000_000,
            "last_alert_ts_us": T0 + 65_000_000,
            "max_risk": 0.93,
            "alert_types": ["PUMP_SUSPECTED"],
            "alert_count": 1,
        }
        return [] if (status and c["status"] != status) else [c]

    def get_case_detail(self, case_id):
        if case_id != f"PEPE-USDT:binance:{T0}":
            return None
        return {
            "case": self.list_cases()[0],
            "alerts": self.list_alerts(),
            "features": [{"symbol": "PEPE-USDT", "exchange": "binance", "window_start_ts_us": T0, "volume_z": 14.2}],
        }

    def update_case_status(self, case_id, status):
        if case_id != f"PEPE-USDT:binance:{T0}":
            return None
        self.case_status = status
        return self.list_cases()[0]

    def get_wallet_risk(self, address_lower):
        return {
            "address": address_lower,
            "risk_score": 0.88,
            "status": "scored",
            "severity": "high",
            "hops_to_nearest_bad": 1,
            "nearest_bad_address": "0x" + "b" * 40,
            "label_sources": ["ofac"],
            "updated_at_ts_us": T0,
        }

    def get_wallet_subgraph(self, address_lower, max_hops=2):
        return {
            "center": address_lower,
            "nodes": [
                {"address": "0x" + "b" * 40, "risk_score": 1.0, "role": "bad_seed", "hop_from_center": 1, "is_exchange": False, "hops_to_bad": 0},
                {"address": address_lower, "risk_score": 0.88, "role": "target", "hop_from_center": 0, "is_exchange": False, "hops_to_bad": 1},
            ],
            "edges": [{"src": "0x" + "b" * 40, "dst": address_lower, "total_usd": 50000.0, "tx_count": 2}],
            "related_wallets": ["0x" + "b" * 40],
        }

    def get_symbol_features(self, symbol, **_kw):
        item = {"symbol": symbol.upper(), "exchange": "binance", "window_start_ts_us": T0, "volume_z": 2.0}
        return {"symbol": symbol.upper(), "exchange": "binance", "latest": item, "count": 1, "items": [item]}

    def list_dq_reports(self, **_kw):
        return [{"source": "binance", "date": "2026-11-16", "records": 1000, "dup_pct": 0.5, "schema_error_pct": 0.0, "gaps": 0, "p95_lag_ms": 120.0, "dlq_count": 0}]

    def get_market_overview(self, **_kw):
        return {"active_pairs": 1, "top_anomalies": [{"symbol": "PEPE-USDT", "volume_z": 14.2}], "heatmap": []}

    def get_cross_venue_comparison(self, **_kw):
        return [{"symbol": "PEPE-USDT", "venues": [{"exchange": "binance", "volume_z": 14.2}]}]

    def get_latest_evaluation_report(self):
        return {"generated_at": "2026-11-16T07:00:00Z", "detectors": [{"detector": "xgboost", "recall": 1.0}]}


def test_full_rest_endpoints():
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    from cg_serving.api import create_app
    from cg_serving.deps import get_repo

    app = create_app(start_background_ws=False)
    repo = _FakeRepo()
    app.dependency_overrides[get_repo] = lambda: repo
    client = TestClient(app)

    assert client.get("/alerts?symbol=pepe").json()["count"] == 1
    assert client.get(f"/cases/PEPE-USDT:binance:{T0}").status_code == 200
    assert client.patch(f"/cases/PEPE-USDT:binance:{T0}", json={"status": "investigating"}).json()["status"] == "investigating"
    addr = "0x" + "a" * 40
    assert client.get(f"/wallets/{addr}/risk").json()["risk_score"] == pytest.approx(0.88)
    assert client.get(f"/wallets/{addr}/subgraph").json()["center"] == addr
    assert client.get(f"/wallets/{addr}/graph").json()["center"] == addr
    assert client.get("/symbols/PEPE-USDT/features").json()["count"] == 1
    assert client.get("/dq/reports").json()["count"] == 1
    assert client.get("/market/overview").json()["active_pairs"] == 1
    assert client.get("/market/cross-venue").json()["count"] == 1
    assert client.get("/evaluation/report").json()["detectors"][0]["detector"] == "xgboost"
    assert client.get("/ui").status_code == 200
