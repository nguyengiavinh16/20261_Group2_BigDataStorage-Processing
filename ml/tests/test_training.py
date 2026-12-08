import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")

from cg_ml.evaluation.events import EventSet  # noqa: E402
from cg_ml.evaluation.metrics import PumpEvent  # noqa: E402
from cg_ml.training import dataset as ds  # noqa: E402
from cryptoguard_common.config import load_config  # noqa: E402

T0 = 20_000 * ds.DAY_US
MIN = 60_000_000


def synthetic(n_days: int = 10):
    """SYNTHETIC data, only to test the code. Metrics on it mean nothing."""
    rng = np.random.default_rng(0)
    rows, events = [], []
    for d in range(n_days):
        announce = T0 + d * ds.DAY_US + 600 * MIN
        events.append(PumpEvent(f"e{d}", "ABC-USDT", "binance", announce))
        for i in range(1440):
            ts = T0 + d * ds.DAY_US + i * MIN
            pump = announce <= ts <= announce + 5 * MIN
            pct = 20.0 if pump else float(rng.normal(0, 1))
            rows.append(
                dict(
                    symbol="ABC-USDT",
                    exchange="binance",
                    window_seconds=60,
                    is_complete=True,
                    window_start_ts_us=ts,
                    window_end_ts_us=ts + MIN,
                    trade_count=500 if pump else 40,
                    volume_usd=1e6 if pump else 1e4,
                    baseline_volume_usd=1e4,
                    volume_z=30.0 if pump else float(rng.normal()),
                    price_change_pct=pct,
                    taker_buy_ratio=0.9 if pump else 0.5,
                    open=1.0,
                    high=1.3 if pump else 1.01,
                    low=0.99,
                    close=1.0,
                    vwap=1.0,
                )
            )
    return pd.DataFrame(rows), events


def test_label_window_is_minus_2_to_plus_10_minutes():
    df, events = synthetic(1)
    y = ds.label_rows(df, events)
    offsets = (df.loc[y == 1, "window_start_ts_us"] - events[0].start_ts_us) // MIN
    assert offsets.tolist() == list(range(-2, 11))


def test_split_is_chronological_and_events_do_not_leak():
    df, events = synthetic()
    s = ds.time_split(df, events)
    assert s["train"].rows.window_start_ts_us.max() < s["val"].rows.window_start_ts_us.min()
    assert s["val"].rows.window_start_ts_us.max() < s["test"].rows.window_start_ts_us.min()
    ids = [e.event_id for name in ("train", "val", "test") for e in s[name].events]
    assert ids == [e.event_id for e in events]


def test_split_needs_three_event_days():
    df, events = synthetic(2)
    with pytest.raises(ValueError):
        ds.time_split(df, events)


def test_features_keep_order_and_nulls():
    df, _ = synthetic(1)
    df.loc[0, ["volume_z", "baseline_volume_usd"]] = None
    x = ds.build_features(df)
    assert tuple(x.columns) == ds.FEATURE_COLUMNS
    assert np.isnan(x.loc[0, "volume_z"]) and np.isnan(x.loc[0, "log_volume_ratio"])


def test_train_end_to_end_and_register(tmp_path, monkeypatch):
    pytest.importorskip("xgboost")
    mlflow = pytest.importorskip("mlflow")
    from cg_ml.training import train

    df, events = synthetic()
    cfg = load_config()
    report, xgb, forest = train.run(df, EventSet(events, []), rule=cfg["detector"]["pump_rule"])
    assert set(report["results"]) == {"xgboost", "isolation_forest", "pump-v1"}
    assert report["results"]["xgboost"]["recall"] == 1.0

    monkeypatch.chdir(tmp_path)
    uri = f"sqlite:///{tmp_path}/mlflow.db"
    train.log_to_mlflow(report, xgb, forest, {"mlflow": {"tracking_uri": uri, "experiment": "t"}})
    loaded = mlflow.pyfunc.load_model(f"models:/{train.MODEL_NAME}/1")
    x = ds.build_features(df.head(700))
    np.testing.assert_allclose(loaded.predict(x), xgb.predict_proba(x)[:, 1], rtol=1e-5)
