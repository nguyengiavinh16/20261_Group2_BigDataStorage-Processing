from datetime import date

import pytest

from cg_ml.evaluation.events import pick_control_days, select_events

MIN = 60_000_000
HOUR = 60 * MIN
T0 = 1_794_812_400_000_000


def row(event_id, symbol="ABC-USDT", quote="USDT", start=T0, has="true", exchange="binance"):
    return {
        "event_id": event_id,
        "symbol": symbol,
        "exchange": exchange,
        "quote": quote,
        "start_ts_us": str(start),
        "has_trade_data": has,
    }


def test_keeps_usd_quoted_events_with_trade_data():
    res = select_events([row("e1"), row("e2", symbol="XYZ-USDC", quote="USDC", start=T0)])
    assert [e.event_id for e in res.events] == ["e1", "e2"]
    assert res.rejected == []


def test_rejects_non_usd_quote_with_reason():
    res = select_events([row("e1", quote="BTC")])
    assert res.events == []
    assert res.rejected[0].reason == "quote_not_usd:BTC"


def test_rejects_when_trade_data_not_verified():
    res = select_events([row("e1", has="false")])
    assert res.rejected[0].reason == "no_trade_data_on_binance_vision"


def test_rejects_duplicate_ids_and_overlapping_events_same_symbol():
    res = select_events(
        [
            row("e1", start=T0),
            row("e1", start=T0 + 5 * HOUR),  # duplicate id
            row("e2", start=T0 + 30 * MIN),  # same symbol, 30 min after e1 -> overlap
            row("e3", start=T0 + 2 * HOUR),  # 2h after e1 -> kept
        ]
    )
    assert [e.event_id for e in res.events] == ["e1", "e3"]
    reasons = {r.event_id: r.reason for r in res.rejected}
    assert reasons["e2"] == "overlaps_previous_event_same_symbol"
    assert any(r.reason == "duplicate_event_id" for r in res.rejected)


def test_same_time_different_symbols_are_not_overlaps():
    res = select_events([row("e1", symbol="ABC-USDT"), row("e2", symbol="XYZ-USDT")])
    assert len(res.events) == 2


def test_pick_control_days_is_deterministic_and_avoids_event_margin():
    events = [date(2026, 11, 10)]
    candidates = [date(2026, 11, d) for d in range(1, 21)]
    first = pick_control_days(candidates, events, 3)
    assert first == pick_control_days(candidates, events, 3)
    assert len(first) == 3
    for d in first:
        assert abs((d - date(2026, 11, 10)).days) > 2


def test_pick_control_days_raises_when_not_enough_days():
    with pytest.raises(ValueError):
        pick_control_days([date(2026, 11, 1)], [date(2026, 11, 1)], 1)


def test_load_events_reads_csv_with_header_only_file(tmp_path):
    from cg_ml.evaluation.events import load_events

    path = tmp_path / "c.csv"
    path.write_text(
        "event_id,symbol,exchange,quote,start_ts_us,has_trade_data\n"
        "e1,ABC-USDT,binance,USDT,1794812400000000,true\n",
        encoding="utf-8",
    )
    res = load_events(path)
    assert res.events[0].symbol == "ABC-USDT"
    empty = tmp_path / "empty.csv"
    empty.write_text(
        "event_id,symbol,exchange,quote,start_ts_us,has_trade_data\n", encoding="utf-8"
    )
    assert load_events(empty).events == []
