import pytest

from cg_serving.mongo_schema import INDEXES
from cg_serving.sinks.alerts_to_mongo import merge_alert_into_case_in_memory, prepare_alert_doc
from cg_serving.sinks.features_to_mongo import normalize_feature_doc

T0 = 1_794_812_400_000_000


def test_every_index_documents_its_access_pattern():
    for collection, specs in INDEXES.items():
        for keys, _options, pattern in specs:
            assert keys and pattern, collection


def test_sink_pure_functions():
    alert = prepare_alert_doc(
        {
            "alert_id": "a-1",
            "case_id": "PEPE-USDT:binance:1794812400000000",
            "alert_type": "PUMP_SUSPECTED",
            "symbol": "PEPE-USDT",
            "exchange": "binance",
            "window_start_ts_us": T0,
            "window_end_ts_us": T0 + 60_000_000,
            "detected_at_ts_us": T0 + 65_000_000,
            "risk_score": 0.92,
            "severity": "critical",
            "reasons": [{"code": "VOLUME_Z_HIGH", "value": 12.0}],
            "rule_version": "pump-v1",
        }
    )
    case_doc = merge_alert_into_case_in_memory(None, alert)
    assert case_doc["alert_count"] == 1 and case_doc["status"] == "open"
    feat = normalize_feature_doc({"exchange": "BINANCE", "symbol": "pepe-usdt", "window_start_ts_us": T0})
    assert feat["exchange"] == "binance" and feat["symbol"] == "PEPE-USDT"


def test_api_health_and_alerts():
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    from cg_serving.api import create_app
    from cg_serving.deps import get_repo

    class StubRepo:
        def list_alerts(self, **_kw):
            return []

    app = create_app(start_background_ws=False)
    app.dependency_overrides[get_repo] = lambda: StubRepo()
    client = TestClient(app)
    assert client.get("/health").json() == {"status": "ok"}
    r = client.get("/alerts")
    assert r.status_code == 200 and r.json() == {"count": 0, "items": [], "next_cursor": None}
