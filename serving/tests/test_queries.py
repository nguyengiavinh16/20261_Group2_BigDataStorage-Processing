import pytest

from cg_serving.queries import (
    QueryError,
    StreamCursor,
    alert_filter,
    case_feature_window,
    check_address,
    check_limit,
    check_symbol,
    decode_cursor,
    encode_cursor,
    features_filter,
    paginate,
    to_api,
)

MIN = 60_000_000
T0 = 1_794_812_400_000_000


@pytest.mark.parametrize("symbol", ["ABC-USDT", "BTC-USDT", "1000PEPE-USDT"])
def test_valid_symbols(symbol):
    assert check_symbol(symbol) == symbol


@pytest.mark.parametrize("symbol", ["abc-usdt", "ABCUSDT", "A-USDT", "", None, "BTC-usdt"])
def test_invalid_symbols_rejected(symbol):
    with pytest.raises(QueryError):
        check_symbol(symbol)


def test_limit_bounds():
    assert check_limit(50, 500) == 50
    with pytest.raises(QueryError):
        check_limit(0, 500)
    with pytest.raises(QueryError):
        check_limit(501, 500)


def test_address_must_be_lowercase_40_hex():
    check_address("0x" + "a" * 40)
    with pytest.raises(QueryError):
        check_address("0x" + "A" * 40)
    with pytest.raises(QueryError):
        check_address("0x123")


def test_cursor_roundtrip():
    cur = encode_cursor(T0, "3f1c2a9e-8b7d-4c1e-9a55-0d2b6f7e1a01")
    assert "=" not in cur and "+" not in cur and "/" not in cur
    assert decode_cursor(cur) == (T0, "3f1c2a9e-8b7d-4c1e-9a55-0d2b6f7e1a01")


@pytest.mark.parametrize("bad", ["!!!", "bnVsbA", "WzEsMl0", encode_cursor(1, "x")[:-3]])
def test_bad_cursor_raises(bad):
    with pytest.raises(QueryError):
        decode_cursor(bad)


def test_alert_filter_empty_is_match_all():
    assert alert_filter() == {}


def test_alert_filter_combines_clauses_with_and():
    q = alert_filter(symbol="ABC-USDT", exchange="binance", min_risk=0.7)
    assert q == {
        "$and": [
            {"symbol": "ABC-USDT"},
            {"exchange": "binance"},
            {"risk_score": {"$gte": 0.7}},
        ]
    }


def test_alert_filter_cursor_is_keyset_not_skip():
    cur = encode_cursor(T0, "id-b")
    q = alert_filter(cursor=cur)
    assert q == {
        "$or": [
            {"detected_at_ts_us": {"$lt": T0}},
            {"detected_at_ts_us": T0, "_id": {"$lt": "id-b"}},
        ]
    }


def test_alert_filter_rejects_inverted_range_and_bad_type():
    with pytest.raises(QueryError):
        alert_filter(from_ts_us=10, to_ts_us=5)
    with pytest.raises(QueryError):
        alert_filter(alert_type="NOT_A_TYPE")
    with pytest.raises(QueryError):
        alert_filter(exchange="bitfinex")


def test_features_filter_requires_valid_symbol_and_exchange():
    q = features_filter(symbol="ABC-USDT", exchange="ALL")
    assert {"symbol": "ABC-USDT"} in q["$and"] and {"exchange": "ALL"} in q["$and"]
    with pytest.raises(QueryError):
        features_filter(symbol="abc")


def test_paginate_returns_cursor_only_when_more_rows_exist():
    rows = [
        {"_id": "c", "detected_at_ts_us": 3},
        {"_id": "b", "detected_at_ts_us": 2},
        {"_id": "a", "detected_at_ts_us": 1},
    ]
    page, nxt = paginate(rows, 2)
    assert [r["_id"] for r in page] == ["c", "b"] and nxt is not None
    assert decode_cursor(nxt) == (2, "b")
    page, nxt = paginate(rows[:2], 2)
    assert len(page) == 2 and nxt is None


def test_to_api_drops_mongo_and_internal_fields():
    doc = {"_id": "x", "alert_id": "x", "alert_ids": ["x"], "computed_at": "d", "symbol": "A-B"}
    assert to_api(doc) == {"alert_id": "x", "symbol": "A-B"}


def test_case_feature_window_pads_30_minutes_each_side():
    case = {"first_alert_ts_us": T0, "last_alert_ts_us": T0 + 2 * MIN}
    lo, hi = case_feature_window(case)
    assert lo == T0 - 30 * MIN and hi == T0 + 32 * MIN


def test_stream_cursor_sends_each_alert_once_and_never_skips_boundary_ties():
    cur = StreamCursor(T0)
    batch1 = [
        {"_id": "a", "detected_at_ts_us": T0 + 1},
        {"_id": "b", "detected_at_ts_us": T0 + 2},
    ]
    assert [d["_id"] for d in cur.accept(batch1)] == ["a", "b"]
    # same timestamp arrives in a later poll (inclusive boundary) plus a new one
    batch2 = [
        {"_id": "b", "detected_at_ts_us": T0 + 2},
        {"_id": "c", "detected_at_ts_us": T0 + 2},
        {"_id": "d", "detected_at_ts_us": T0 + 3},
    ]
    assert [d["_id"] for d in cur.accept(batch2)] == ["c", "d"]
    assert cur.accept(batch2) == []
    assert cur.last_ts == T0 + 3


def test_case_payload_orders_alerts_and_strips_internal_fields():
    from cg_serving.queries import case_payload

    case = {
        "_id": "c1",
        "case_id": "c1",
        "alert_ids": ["b", "a"],
        "computed_at": "x",
        "first_alert_ts_us": T0,
        "last_alert_ts_us": T0 + MIN,
    }
    alerts = [
        {"_id": "b", "alert_id": "b", "window_start_ts_us": T0 + MIN},
        {"_id": "a", "alert_id": "a", "window_start_ts_us": T0},
    ]
    features = [{"_id": "f1", "window_start_ts_us": T0, "close": 1.0}]
    out = case_payload(case, alerts, features)
    assert "alert_ids" not in out["case"] and "_id" not in out["case"]
    assert [a["alert_id"] for a in out["alerts"]] == ["a", "b"]
    assert out["features"] == [{"window_start_ts_us": T0, "close": 1.0}]
