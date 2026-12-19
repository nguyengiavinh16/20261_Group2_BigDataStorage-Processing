"""DET-02/03/05. R3 assumptions for review against BAT-01/05 and MLS-01.

Synthetic trades and BTC prices only. These tests do not certify R4 Gold or O6.
"""

from datetime import timedelta

import pytest

from cg_ml.evaluation.metrics import PumpEvent, evaluate
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import floor_to_window, iso_to_us
from detector.historical_data import MINUTE_US, baseline_snapshots, convert_trade, event_catalog
from detector.offline_replay import replay_alerts, replay_features

EVENT = event_catalog()["GTO"]
START = EVENT.center(EVENT.event_day)
V2 = load_config("local", env={})["detector"] | {"pipeline": "v2"}


def _trade(ts, prices, price="0.001"):
    row = [str(ts), price, "1", price, str(ts), "false", "true"]
    trade = convert_trade(row, prices, EVENT) | {"ingest_ts_us": ts}
    validate(trade, "canonical_trade.v1")
    return trade


def _snapshots(age_days):
    snapshot = {
        "as_of_date": str(EVENT.event_day - timedelta(days=age_days)),
        "n_windows": 20,
        "mean_volume_usd": 100,
        "std_volume_usd": 10,
    }
    return {f"baseline:{EVENT.symbol}:{venue}:16": snapshot for venue in ("binance", "ALL")}


@pytest.mark.parametrize("time", ["00:00:00", "10:05:20"])
def test_usd_requires_immediately_preceding_closed_btc_candle(time):
    ts = iso_to_us(f"{EVENT.event_day}T{time}Z")
    minute = floor_to_window(ts, 60)
    prices = {minute - 2 * MINUTE_US: 8000, minute: 30000}
    assert _trade(ts, prices)["quote_qty_usd"] is None
    prices[minute - MINUTE_US] = 20000
    assert _trade(ts, prices)["quote_qty_usd"] == 20


def test_partly_unpriced_minute_is_occupied_even_when_empty_minutes_are_zero():
    start = EVENT.center(EVENT.baseline_day)
    prices = {start - MINUTE_US: 20000, start: 21000}
    trades = [
        _trade(start, prices),
        _trade(start + MINUTE_US, prices),
        _trade(start + MINUTE_US + 1, {}),
    ]
    assert baseline_snapshots(trades, EVENT) == {}  # only one usable minute
    filled = baseline_snapshots(trades, EVENT, include_empty=True)
    assert len(filled) == 2
    for snapshot in filled.values():
        assert snapshot["n_windows"] == 59  # 1 priced + 58 empty
        assert snapshot["mean_volume_usd"] == pytest.approx(20 / 59)


@pytest.mark.parametrize(
    ("age", "status", "source", "mean"),
    [
        (1, "hit", "snapshot", 100),
        (0, "future", "ema", 20),
        (-1, "future", "ema", 20),
        (4, "stale", "ema", 20),
    ],
)
def test_replay_snapshot_date_controls_ema_fallback(age, status, source, mean):
    minutes = [START + i * MINUTE_US for i in range(6)]
    trades = [_trade(ts, {ts - MINUTE_US: 20000}) for ts in minutes]
    history = replay_features({"trades": trades, "snapshots": _snapshots(age)}, V2, "date-test")
    assert len(history) == 12
    for row in history:
        validate(row.feature, "symbol_features_1m.v1")
        assert row.redis_status == status
        if status != "hit" and row.feature["window_start_ts_us"] < minutes[-1]:
            assert row.feature["volume_z"] is None
        else:
            assert row.baseline_source == source
            assert row.feature["baseline_volume_usd"] == mean


def _trial_label(row, features):
    # BAT-01 uses pump_id / announce_ts_us and does not supply a quote column.
    if row["has_trade_data"] != "true":
        raise ValueError("no_trade_data_on_binance_vision")
    quote = row["symbol"].split("-")[1]
    if not any(
        f.feature["symbol"] == row["symbol"]
        and f.feature["exchange"] == row["exchange"]
        and f.feature["volume_usd"] is not None
        for f in features
    ):
        raise ValueError(f"quote_not_usd:{quote}")
    return PumpEvent(
        event_id=row["pump_id"],
        symbol=row["symbol"],
        exchange=row["exchange"],
        start_ts_us=int(row["announce_ts_us"]),
    )


def test_bat01_csv_mapping_for_r3_usd_backed_probe_only():
    row = {
        "pump_id": "GTO-BTC:binance:1604419200000000",
        "symbol": "GTO-BTC",
        "exchange": "binance",
        "announce_ts_us": "1604419200000000",
        "has_trade_data": "true",
    }
    prices = {START - MINUTE_US: 20000}
    trades = [_trade(START + i, prices) for i in range(20)] + [_trade(START + 20, prices, "0.0012")]
    data = {"trades": trades, "snapshots": _snapshots(1)}
    features = replay_features(data, V2, "usd-backed")
    with pytest.raises(ValueError, match="no_trade_data_on_binance_vision"):
        _trial_label(row | {"has_trade_data": "false"}, features)
    unknown = replay_features(data | {"trades": [_trade(START, {})]}, V2, "unpriced")
    with pytest.raises(ValueError, match="quote_not_usd:BTC"):
        _trial_label(row, unknown)
    label = _trial_label(row, features)
    assert label.start_ts_us == START and label.symbol == EVENT.symbol
    alerts = [a for a in replay_alerts(features, V2) if a["exchange"] == label.exchange]
    for alert in alerts:
        validate(alert, "alert.v1")
    result = evaluate(alerts, [label], days_covered=1)
    assert result.delays_s == {row["pump_id"]: 60}
