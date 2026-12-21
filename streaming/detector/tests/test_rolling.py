import json
from pathlib import Path

import pytest

from cryptoguard_common.contracts import validate
from cryptoguard_common.features import window_features
from cryptoguard_common.timeutil import floor_to_window
from detector.rolling import MINUTE_US, adaptive_rule, roll, side_volumes

FIXTURE = Path(__file__).with_name("fixtures") / "pump_dump_trades.jsonl"
TRADE = json.loads(FIXTURE.read_bytes().splitlines()[0])
START = floor_to_window(TRADE["event_ts_us"], 60)
PUMP = {"price_change_pct_min": 15.0, "volume_z_min": 5.0}


def _minute(i, pct=0, *, qty=1, side="buy", missing=False, late=False):
    start = START + i * MINUTE_US
    rows = []
    for j, price in enumerate((100, 100 + pct)):
        trade_id = str(i * 2 + j)
        trade = TRADE | {
            "event_id": f"binance:BTCUSDT:{trade_id}",
            "trade_id": trade_id,
            "event_ts_us": start + j,
            "ingest_ts_us": start + j,
            "qty": qty,
            "price": price,
            "quote_qty": price * qty,
            "quote_qty_usd": None if missing else price * qty,
            "taker_side": side,
        }
        validate(trade, "canonical_trade.v1")
        rows.append(trade)
    feature = window_features(
        reversed(rows),
        symbol=TRADE["symbol"],
        exchange=TRADE["exchange"],
        replay_run_id=TRADE["replay_run_id"],
        window_seconds=60,
        window_start_ts_us=start,
        computed_at_ts_us=start + MINUTE_US,
        is_complete=not late,
    )
    feature["volume_z"] = None if missing else 6.0
    validate(feature, "symbol_features_1m.v1")
    return feature, rows


def _push(history, i, pct=0, *, minutes=10, **kwargs):
    feature, trades = _minute(i, pct, **kwargs)
    return roll(history, feature, side_volumes(trades), history_minutes=minutes)


def test_rolling_equals_direct_aggregation_including_unknown_side():
    state, trades = None, []
    for i, side in enumerate(("sell", "unknown", "buy", "buy", "buy")):
        feature, rows = _minute(i, i + 1, qty=i + 1, side=side)
        trades.extend(rows)
        state, summary = roll(state, feature, side_volumes(reversed(rows)), history_minutes=10)
    expected = window_features(
        reversed(trades),
        symbol=TRADE["symbol"],
        exchange=TRADE["exchange"],
        replay_run_id=TRADE["replay_run_id"],
        window_start_ts_us=START,
        window_seconds=300,
        computed_at_ts_us=START + 5 * MINUTE_US,
    )
    validate(expected, "symbol_features_1m.v1")
    assert summary["observed_minutes"] == 5
    assert summary["taker_buy_ratio"] == pytest.approx(12 / 13)
    for key, value in summary.items():
        if key != "observed_minutes":
            assert value == expected[key]


def test_gaps_boundaries_late_replacement_and_missing_usd():
    state, first = _push(None, 0, qty=999)
    assert first["observed_minutes"] == 1
    assert not first["is_complete"]
    state, _ = _push(state, 1, side="unknown", missing=True)
    state, old = _push(state, 5, side="unknown")
    assert old["window_start_ts_us"] == START + MINUTE_US
    assert old["observed_minutes"] == 2
    assert old["volume_usd"] is old["taker_buy_ratio"] is None
    assert old["volume_base"] == 4
    restored = json.loads(json.dumps(state))
    revised, as_of_one = _push(restored, 1, qty=3, late=True)
    assert restored == state
    assert as_of_one["observed_minutes"] == 2  # excludes minute five
    again, latest = _push(revised, 5, side="unknown")
    assert again == revised
    assert latest["volume_base"] == 8
    assert latest["volume_usd"] == 800
    assert latest["taker_buy_ratio"] == 1
    assert old["volume_usd"] is None
    for i in (4, 3, 2):
        again, _ = _push(again, i)
    _, full = _push(again, 5)
    assert full["observed_minutes"] == 5
    assert not full["is_complete"]  # revised minute one was late


def _threshold(state, feature, minimum=3):
    rule = adaptive_rule(
        state, feature, PUMP, min_samples=minimum, price_floor_pct=5.0, mad_factor=2.0
    )
    assert rule["volume_z_min"] == PUMP["volume_z_min"]
    assert PUMP["price_change_pct_min"] == 15.0
    return rule["price_change_pct_min"]


@pytest.mark.parametrize(
    ("returns", "expected"),
    [
        ((1, 3, 8), 7.0),  # median 3 and MAD 2
        ((-1, 0, 1), 5.0),  # floor
        ((0, 10, 20), 15.0),  # ceiling
        ((1, 1, 3), 15.0),  # zero MAD
        ((1, 3), 15.0),  # insufficient samples
    ],
)
def test_mad_ignores_current_future_incomplete_and_unscored_minutes(returns, expected):
    state = []
    for i, pct in enumerate(returns):
        state, _ = _push(state, i, pct)
    state, _ = _push(state, 3, 99, missing=True)
    state, _ = _push(state, 4, 99, late=True)
    state, _ = _push(state, 5, 99)
    state, _ = _push(state, 6, 99)
    feature, _ = _minute(5, 99)
    assert _threshold(state, feature) == expected
    assert _threshold(state, feature | {"volume_z": None}) == 15.0


def test_event_time_retention_bounds_history_and_rejects_mixed_keys():
    state = []
    for i in range(15):
        state, _ = _push(state, i, i, minutes=7)
    assert len(state) == 8
    state, _ = _push(state, 100, minutes=7)
    assert len(state) == 1
    feature, _ = _minute(100)
    for change in ({"exchange": "ALL"}, {"symbol": "ETH-USDT"}, {"replay_run_id": None}):
        with pytest.raises(ValueError, match="keyed"):
            roll(state, feature | change, (1, 1), history_minutes=7)
