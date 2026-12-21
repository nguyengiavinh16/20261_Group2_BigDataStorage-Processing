import json
from datetime import date

import pytest

from cg_batch import gold, spark_io
from cg_batch.jobs import gold_symbol_features as job
from cryptoguard_common.contracts import validate
from cryptoguard_common.features import window_features

DAY0 = 1_604_016_000_000_000  # 2020-10-30T00:00Z
MIN = 60_000_000
HOUR = 60 * MIN
DAY = 24 * HOUR


def trade(ts, *, i, exchange="binance", qty=10.0, price=0.001, usd=13.5, side="buy"):
    return {
        "symbol": "GTO-BTC",
        "exchange": exchange,
        "trade_id": str(i),
        "price": price,
        "qty": qty,
        "quote_qty": price * qty,
        "quote_qty_usd": usd,
        "taker_side": side,
        "event_ts_us": ts,
    }


def minute(ts, usd, i=0):
    return window_features(
        [trade(ts + 1, i=i, usd=usd)],
        symbol="GTO-BTC",
        exchange="binance",
        window_seconds=60,
        window_start_ts_us=ts,
        computed_at_ts_us=1,
    )


def test_symbol_features_matches_the_shared_function_per_exchange_and_all():
    trades = [
        trade(DAY0 + 1, i=1),
        trade(DAY0 + 2, i=2, exchange="okx", side="sell"),
        trade(DAY0 + MIN + 5, i=3, price=0.002),
    ]
    out = gold.symbol_features(trades, symbol="GTO-BTC", window_seconds=60, computed_at_ts_us=7)
    by_key = {(f["exchange"], f["window_start_ts_us"]): f for f in out}
    assert sorted(by_key) == [
        ("ALL", DAY0),
        ("ALL", DAY0 + MIN),
        ("binance", DAY0),
        ("binance", DAY0 + MIN),
        ("okx", DAY0),
    ]
    expected = window_features(
        trades[:2],
        symbol="GTO-BTC",
        exchange="ALL",
        window_seconds=60,
        window_start_ts_us=DAY0,
        computed_at_ts_us=7,
    )
    assert by_key[("ALL", DAY0)] == expected  # parity: batch = the detector's function
    assert by_key[("ALL", DAY0)]["taker_buy_ratio"] == 0.5
    for f in out:
        validate(f, "symbol_features_1m.v1")


def test_window_source_is_the_published_file_when_it_has_any_trade_of_the_window():
    trades = [
        trade(DAY0 + 1, i=1) | {"source": "live"},
        trade(DAY0 + 2, i=2)
        | {"source": "binance_vision"},  # hole of the live stream, filled later
        trade(DAY0 + 3, i=3) | {"source": "live"},
        trade(DAY0 + 4, i=4, exchange="okx") | {"source": "live"},
        trade(DAY0 + MIN, i=5) | {"source": "live"},
    ]
    assert gold.window_sources(trades, window_seconds=60) == {
        ("binance", DAY0): "binance_vision",
        ("ALL", DAY0): "binance_vision",
        ("okx", DAY0): "live",
        ("binance", DAY0 + MIN): "live",
        ("ALL", DAY0 + MIN): "live",
    }


def test_baseline_counts_quiet_minutes_as_zero_and_skips_unknown_usd():
    feats = [
        minute(DAY0 + d * DAY, 600.0, d) for d in (0, 1)
    ]  # one 600 USD minute at 00:00 per day
    unknown = dict(feats[0], window_start_ts_us=DAY0 + 2 * MIN, volume_usd=None)
    rows = gold.baseline_rows([*feats, unknown], as_of=date(2020, 11, 1), baseline_days=7)
    hour0 = next(r for r in rows if r["hour_of_day"] == 0)
    assert hour0["n_windows"] == 2 * 60 - 1  # the unknown-USD minute is left out
    assert hour0["mean_volume_usd"] == pytest.approx(1200.0 / 119)
    assert {r["hour_of_day"] for r in rows} == set(range(24))
    assert all(r["mean_volume_usd"] == 0.0 for r in rows if r["hour_of_day"] != 0)


def test_features_with_baselines_gives_pump_day_a_volume_z():
    # 7 quiet days with one 100 USD minute at 16:00, then a 10,000 USD pump minute
    feats = [minute(DAY0 + d * DAY + 16 * HOUR, 10_000.0 if d == 7 else 100.0, d) for d in range(8)]
    pump_day = date(2020, 11, 6)
    out, baselines = gold.features_with_baselines(
        feats, days=[pump_day], baseline_days=7, export_as_of=date(2020, 11, 7)
    )
    assert [f["window_start_ts_us"] for f in out] == [DAY0 + 7 * DAY + 16 * HOUR]
    assert out[0]["volume_z"] > 5.0
    assert out[0]["baseline_volume_usd"] == pytest.approx(100 / 60)
    assert {b["as_of_date"] for b in baselines} == {pump_day, date(2020, 11, 7)}
    validate(out[0], "symbol_features_1m.v1")


def test_redis_baseline_contract():
    row = {
        "symbol": "GTO-BTC",
        "exchange": "binance",
        "hour_of_day": 16,
        "mean_volume_usd": 1.5,
        "std_volume_usd": 0.5,
        "n_windows": 420,
        "as_of_date": date(2020, 11, 3),
    }
    assert gold.redis_baseline_key("GTO-BTC", "binance", 16) == "baseline:GTO-BTC:binance:16"
    assert json.loads(gold.redis_baseline_value(row)) == {
        "mean_volume_usd": 1.5,
        "std_volume_usd": 0.5,
        "n_windows": 420,
        "as_of_date": "2020-11-03",
    }

    class FakeRedis:
        def __init__(self):
            self.ops = []

        def pipeline(self, transaction):
            return self

        def set(self, key, value, ex=None):
            self.ops.append((key, ex))

        def execute(self):
            pass

    fake = FakeRedis()
    assert job.export_baselines(fake, [row]) == 1
    assert fake.ops == [("baseline:GTO-BTC:binance:16", 3 * 24 * 3600)]


def test_job_input_days_and_symbols():
    assert job.input_days(["2020-11-03"], 2) == ["2020-11-01", "2020-11-02", "2020-11-03"]
    assert job.canonical_symbols(["GTOBTC", "ETH-USDT"]) == ["ETH-USDT", "GTO-BTC"]


def test_spark_io_pandas_round_trip_keeps_nulls_as_none():
    rows = [{"event_ts_us": 1, "quote_qty_usd": None, "is_complete": True, "symbol": "X"}]
    pdf = spark_io.frame(rows, ("event_ts_us", "quote_qty_usd", "is_complete", "symbol"))
    assert str(pdf["event_ts_us"].dtype) == "Int64" and str(pdf["is_complete"].dtype) == "boolean"
    back = spark_io.pandas_records(pdf)
    assert back == rows and type(back[0]["event_ts_us"]) is int
    empty = spark_io.concat_frames([], ("event_ts_us", "symbol"))
    assert list(empty.columns) == ["event_ts_us", "symbol"] and len(empty) == 0
