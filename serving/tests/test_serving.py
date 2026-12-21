import pytest

from cg_serving.mongo_schema import INDEXES


def test_every_index_documents_its_access_pattern():
    for collection, specs in INDEXES.items():
        for keys, _options, pattern in specs:
            assert keys and pattern, collection


def test_features_unique_key_includes_window_seconds():
    specs = INDEXES["symbol_features_recent"]
    unique = [keys for keys, options, _ in specs if options.get("unique")]
    assert [k for k, _ in unique[0]] == [
        "symbol",
        "exchange",
        "window_seconds",
        "window_start_ts_us",
    ]


def test_api_health():
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient

    from cg_serving.api import app

    assert TestClient(app).get("/health").json() == {"status": "ok"}
