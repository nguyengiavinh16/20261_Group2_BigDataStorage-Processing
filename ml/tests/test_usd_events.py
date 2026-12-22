"""Rule 2 for TRAINING: non-USD-quoted events are accepted when the Gold features carry USD volume."""

import csv

import pandas as pd

from cg_ml.evaluation.events import select_events
from cg_ml.training import check_data
from cg_ml.training import dataset as ds
from cg_ml.training.train import load_event_set

DAY = ds.DAY_US
T0 = 20_000 * DAY + 16 * 3_600_000_000  # 16:00 UTC on some day


def ev(event_id, symbol, quote, start=T0):
    return {
        "event_id": event_id,
        "symbol": symbol,
        "exchange": "binance",
        "quote": quote,
        "start_ts_us": str(start),
        "has_trade_data": "true",
    }


def test_btc_quoted_event_is_accepted_only_for_symbols_with_usd_volume():
    rows = [ev("a", "GTO-BTC", "BTC"), ev("b", "XYZ-BTC", "BTC", start=T0 + 5 * DAY)]
    res = select_events(rows, usd_symbols=frozenset({"GTO-BTC"}))
    assert [e.event_id for e in res.events] == ["a"]
    assert [(r.event_id, r.reason) for r in res.rejected] == [("b", "quote_not_usd:BTC")]


def test_without_usd_symbols_the_rule_stays_strict_as_for_replay_evaluation():
    res = select_events([ev("a", "GTO-BTC", "BTC")])
    assert res.events == [] and res.rejected[0].reason == "quote_not_usd:BTC"


def frame(symbol="GTO-BTC", usd_share=1.0, n=10) -> pd.DataFrame:
    rows = [
        {
            "symbol": symbol,
            "exchange": "binance",
            "window_seconds": 60,
            "is_complete": True,
            "window_start_ts_us": T0 + i * 60_000_000,
            "window_end_ts_us": T0 + (i + 1) * 60_000_000,
            "volume_usd": 5.0 if i < n * usd_share else None,
            "volume_z": 1.0,
        }
        for i in range(n)
    ]
    return pd.DataFrame(rows)


def test_usd_symbols_needs_volume_usd_on_most_windows():
    rows = pd.concat([frame("AAA-BTC", 1.0), frame("BBB-BTC", 0.5)])
    assert ds.usd_symbols(rows) == frozenset({"AAA-BTC"})
    assert ds.usd_symbols(rows.iloc[0:0]) == frozenset()


def test_load_event_set_reads_gold_pump_cases_layout(tmp_path):
    path = tmp_path / "pump_cases.csv"  # gold.pump_cases: pump_id / announce_ts_us, no quote column
    with path.open("w", newline="") as f:
        w = csv.DictWriter(
            f, ["pump_id", "symbol", "exchange", "announce_ts_us", "has_trade_data", "notes"]
        )
        w.writeheader()
        w.writerow(
            {
                "pump_id": "GTO-BTC:binance:1",
                "symbol": "GTO-BTC",
                "exchange": "binance",
                "announce_ts_us": T0,
                "has_trade_data": True,
                "notes": "",
            }
        )
    assert load_event_set(path).events == []
    kept = load_event_set(path, usd_symbols=frozenset({"GTO-BTC"})).events
    assert [e.event_id for e in kept] == ["GTO-BTC:binance:1"]


def test_check_data_reports_events_accepted_through_usd_volume(tmp_path, capsys):
    features, events = tmp_path / "f.csv", tmp_path / "e.csv"
    frame(n=30).assign(
        source="binance_vision",
        window_start_ts_us=lambda d: d.window_start_ts_us - 5 * 60_000_000,
        window_end_ts_us=lambda d: d.window_end_ts_us - 5 * 60_000_000,
    ).to_csv(features, index=False)
    events.write_text(
        "pump_id,symbol,exchange,announce_ts_us,has_trade_data\n"
        f"GTO-BTC:binance:1,GTO-BTC,binance,{T0},True\n"
    )
    code = check_data.main(["--features", str(features), "--events", str(events)])
    out = capsys.readouterr().out
    assert "events accepted through USD-converted volume (non-USD quote): 1" in out
    assert "events with at least one labelled window: 1" in out
    assert code == 1 and "pre-event normal windows" in out  # no history before the guard interval
