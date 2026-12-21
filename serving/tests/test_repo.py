"""Pagination and filtering end to end through Repo + FakeDB (no Mongo needed)."""

from fakes import FakeDB

from cg_serving.queries import alert_filter, decode_cursor, paginate, to_api
from cg_serving.repo import Repo

MIN = 60_000_000
T0 = 1_794_812_400_000_000


def make_alert(i: int, symbol: str = "ABC-USDT", risk: float = 0.9) -> dict:
    aid = f"alert-{i:03d}"
    return {
        "_id": aid,
        "alert_id": aid,
        "schema_version": "1.0",
        "case_id": f"{symbol}:binance:{T0}",
        "alert_type": "PUMP_SUSPECTED",
        "symbol": symbol,
        "exchange": "binance",
        "window_start_ts_us": T0 + i * MIN,
        "window_end_ts_us": T0 + (i + 1) * MIN,
        "detected_at_ts_us": T0 + i * MIN + 5_000_000,
        "risk_score": risk,
    }


def _repo(alerts):
    db = FakeDB()
    db["alerts"].docs = [dict(a) for a in alerts]
    return Repo(db)


def _walk_pages(repo, limit, **filters):
    seen, cursor = [], None
    while True:
        q = alert_filter(cursor=cursor, **filters)
        page, cursor = paginate(repo.alerts(q, limit + 1), limit)
        seen.extend(d["alert_id"] for d in page)
        if cursor is None:
            return seen


def test_cursor_walk_returns_every_alert_exactly_once_newest_first():
    alerts = [make_alert(i) for i in range(25)]
    repo = _repo(alerts)
    ids = _walk_pages(repo, limit=7)
    assert len(ids) == 25 and len(set(ids)) == 25
    assert ids == sorted(ids, reverse=True)  # alert-024 first


def test_filters_by_symbol_and_min_risk_before_paging():
    alerts = [make_alert(i, symbol="ABC-USDT", risk=0.9) for i in range(5)]
    alerts += [make_alert(10 + i, symbol="XYZ-USDT", risk=0.5) for i in range(5)]
    repo = _repo(alerts)
    ids = _walk_pages(repo, limit=2, symbol="ABC-USDT", min_risk=0.7)
    assert len(ids) == 5 and all(i.startswith("alert-00") for i in ids)


def test_replay_alerts_never_appear_in_live_collection_query():
    live = [make_alert(1)]
    replay = [dict(make_alert(2), replay_run_id="run-1")]
    repo = _repo(live)  # live collection only holds live alerts (sink guarantees this)
    repo.db["alerts_replay"].docs = replay
    assert [d["alert_id"] for d in repo.alerts({}, 10)] == ["alert-001"]


def test_get_by_id_and_api_shape():
    repo = _repo([make_alert(3)])
    doc = repo.alert("alert-003")
    shaped = to_api(doc)
    assert "_id" not in shaped and shaped["alert_id"] == "alert-003"
    assert repo.alert("missing") is None


def test_next_cursor_decodes_to_last_item_of_page():
    repo = _repo([make_alert(i) for i in range(4)])
    page, cursor = paginate(repo.alerts({}, 3), 2)
    ts, doc_id = decode_cursor(cursor)
    assert doc_id == page[-1]["_id"] and ts == page[-1]["detected_at_ts_us"]


def test_features_newest_returns_latest_rows_in_ascending_order():
    db = FakeDB()
    db["symbol_features_recent"].docs = [
        {
            "_id": f"k{i}",
            "symbol": "ABC-USDT",
            "exchange": "ALL",
            "window_start_ts_us": T0 + i * MIN,
        }
        for i in range(10)
    ]
    repo = Repo(db)
    query = {"symbol": "ABC-USDT", "exchange": "ALL"}
    newest = [d["window_start_ts_us"] for d in repo.features(query, 3, newest=True)]
    assert newest == [T0 + 7 * MIN, T0 + 8 * MIN, T0 + 9 * MIN]
    oldest = [d["window_start_ts_us"] for d in repo.features(query, 3)]
    assert oldest == [T0, T0 + MIN, T0 + 2 * MIN]


def test_case_alerts_are_fetched_by_case_id():
    db = FakeDB()
    db["alerts"].docs = [make_alert(1), make_alert(2)]
    repo = Repo(db)
    rows = repo.case_alerts(f"ABC-USDT:binance:{T0}")
    assert len(rows) == 2
