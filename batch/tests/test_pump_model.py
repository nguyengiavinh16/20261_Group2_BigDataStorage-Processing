import json
import os
import subprocess
import sys

import numpy as np
import pandas as pd
import pytest

from cg_batch import pump_compare as pc
from cg_batch import pump_model as pm
from cg_ml.evaluation.metrics import PumpEvent

DAY0 = 1_604_188_800_000_000  # 2020-11-01T00:00Z


def gold_rows(days=3, symbol="GTO-BTC", seed=0):
    """Random windows with quiet minutes in between, like a small coin."""
    rng = np.random.default_rng(seed)
    minutes = np.flatnonzero(rng.random(days * 1440) < 0.4)
    close = 1 + rng.random(len(minutes))
    start = DAY0 + minutes * pm.MINUTE_US
    return pd.DataFrame(
        {
            "symbol": symbol,
            "exchange": "binance",
            "window_seconds": 60,
            "window_start_ts_us": start,
            "window_end_ts_us": start + pm.MINUTE_US,
            "is_complete": True,
            "trade_count": rng.integers(1, 50, len(minutes)),
            "volume_usd": rng.random(len(minutes)) * 1000,
            "open": close * 0.99,
            "high": close * 1.01,
            "low": close * 0.98,
            "close": close,
            "vwap": close,
            "price_change_pct": 1.0,
            "taker_buy_ratio": 0.5,
            "volume_z": rng.normal(size=len(minutes)),
            "baseline_volume_usd": 100.0,
        }
    )


def test_context_uses_only_the_past():
    rows = gold_rows()
    cut = len(rows) // 2
    changed = rows.copy()
    for c in ("volume_usd", "trade_count", "close", "high", "volume_z"):
        changed.loc[cut + 1 :, c] = changed.loc[cut + 1 :, c] * 7 + 3
    before, after = pm.context_features(rows), pm.context_features(changed)
    pd.testing.assert_frame_equal(before.iloc[: cut + 1], after.iloc[: cut + 1])
    assert not before.iloc[cut + 1 :].equals(after.iloc[cut + 1 :])


def test_one_previous_day_gives_the_same_features_as_the_full_history():
    rows = gold_rows()
    last = rows["window_start_ts_us"] >= DAY0 + 2 * pm.DAY_US
    recent = rows[rows["window_start_ts_us"] >= DAY0 + pm.DAY_US]
    last = rows.index[last]
    full, tail = pm.context_features(rows).loc[last], pm.context_features(recent).loc[last]
    np.testing.assert_allclose(full, tail, rtol=1e-4)


def test_context_values_and_missing_history():
    minutes = [0, 10, 70, 71]
    rows = (
        gold_rows()
        .iloc[:4]
        .assign(
            window_start_ts_us=[DAY0 + m * pm.MINUTE_US for m in minutes],
            close=[1.0, 2.0, 4.0, 5.0],
            high=[1.0, 2.0, 4.0, 5.0],
            volume_usd=[60.0, 120.0, 10.0, None],
            volume_z=[0.0, 3.0, 1.0, 1.0],
        )
    )
    out = pm.context_features(rows)
    assert np.isnan(out["ret_60"].iloc[1]) and out["ret_5"].iloc[1] == pytest.approx(100)
    assert out["ret_60"].iloc[2] == pytest.approx(100)  # 4.0 against 2.0 at minute 10
    assert out["log_vol_vs_60m"].iloc[2] == pytest.approx(np.log1p(10) - np.log1p(120 / 60))
    assert out["max_z_prev_60"].iloc[2] == 3.0 and np.isnan(out["max_z_prev_360"].iloc[2])
    assert np.isnan(out["log_vol_vs_60m"].iloc[3])  # its own USD volume is unknown


def test_cooldown_is_per_symbol():
    alerts = pd.DataFrame(
        {
            "symbol": ["A", "A", "B", "A"],
            "window_start_ts_us": [m * pm.MINUTE_US for m in (0, 59, 59, 60)],
        }
    )
    assert pm.cooldown_mask(alerts, 60).tolist() == [True, False, True, True]


def test_load_and_score(tmp_path):
    xgboost = pytest.importorskip("xgboost")
    from cg_ml.training.dataset import FEATURE_COLUMNS, build_features

    rows = pd.concat([gold_rows(), gold_rows(symbol="EVX-BTC", seed=1)], ignore_index=True)
    names = [*FEATURE_COLUMNS, *pm.CONTEXT_FEATURES]
    x = build_features(rows).join(
        pd.concat([pm.context_features(g) for _, g in rows.groupby("symbol")])
    )[names]
    model = xgboost.XGBClassifier(n_estimators=5, max_depth=2).fit(x, rows["volume_usd"] > 900)
    model.save_model(tmp_path / "m.json")
    report = tmp_path / "r.json"
    report.write_text(json.dumps({"features": names, "threshold": 0.3, "cooldown_minutes": 60}))
    out = pm.PumpModel.load(tmp_path / "m.json", report).score(rows.sample(frac=1, random_state=0))
    want = rows[["symbol", "window_start_ts_us"]].assign(p=model.predict_proba(x)[:, 1])
    got = out.merge(want, on=["symbol", "window_start_ts_us"])
    np.testing.assert_allclose(got["score"], got["p"], rtol=1e-5)
    assert 0 < out["is_alert"].sum() < out["above_threshold"].sum()

    report.write_text(
        json.dumps({"features": names[::-1], "threshold": 0.3, "cooldown_minutes": 60})
    )
    with pytest.raises(ValueError, match="other features"):
        pm.PumpModel.load(tmp_path / "m.json", report)


@pytest.fixture(scope="module")
def benchmark():
    """40 days of one coin with a pump at noon of every second day: 30x volume and trades for 5 minutes."""
    gold, events = gold_rows(days=40), []
    for day in range(1, 40, 2):
        start = DAY0 + day * pc.DAY_US + 720 * pc.MINUTE_US
        events.append(PumpEvent(f"e{day}", "GTO-BTC", "binance", start))
        hot = gold["window_start_ts_us"].between(start, start + 4 * pc.MINUTE_US)
        gold.loc[hot, ["volume_usd", "trade_count"]] *= 30
        gold.loc[hot, "volume_z"] = 40.0
    return pc.Benchmark.build(gold, events)


def test_training_never_sees_the_scored_period_or_the_ambiguous_band(benchmark):
    b, ts = benchmark, benchmark.rows["window_start_ts_us"].to_numpy()
    splits = b.splits()
    for train, scored in splits:
        assert ts[train].max() < ts[scored].min() - 2 * 60 * pc.MINUTE_US
        assert not (train & (b.match >= 0) & (b.y == 0)).any()
    folds = np.sum([scored for _, scored in splits[:-1]], axis=0)
    assert folds.max() == 1  # every minute is scored by one fold at most
    assert ts[folds == 1].max() < b.test_start


def test_the_test_period_changes_neither_threshold_nor_choice(benchmark):
    pytest.importorskip("sklearn")
    pytest.importorskip("xgboost")
    b = benchmark
    candidate = pc.candidates(1)["logistic_regression"]
    model, first = b.run(candidate)
    x = b.x.copy()
    x.loc[b.splits()[-1][1]] = 0.0
    changed = pc.Benchmark(b.rows, x, b.y, b.match, b.events, b.test_start)
    second = changed.run(candidate)[1]
    assert (first["threshold"], first["cv"]) == (second["threshold"], second["cv"])
    assert first["test"] != second["test"]
    assert first["test"]["detected"] == first["test"]["events"] == 6
    assert hasattr(model, "predict_proba")


def test_evaluate_counts_events_once_and_mutes_repeats(benchmark):
    b = benchmark
    where = np.ones(len(b.rows), dtype=bool)
    r = b.evaluate(where, (b.y == 1).astype(float), 0.5)
    assert (r["detected"], r["alerts"], r["false_alerts"], r["f1"]) == (20, 20, 0, 1.0)
    quiet = b.evaluate(where, np.zeros(len(b.rows)), 0.5)
    assert (quiet["detected"], quiet["alerts"], quiet["f1"]) == (0, 0, 0.0)


def result(f1, pr_auc=0.5, **more):
    return {"cv": {"f1": f1, "pr_auc": pr_auc}, "test": {"f1": 1 - f1}} | more


def test_choose_uses_out_of_fold_scores_and_drops_models_noisy_on_live_data():
    r = {"a": result(0.8), "b": result(0.9, live_per_day=9.0), "c": result(0.8, 0.6)}
    assert pc.choose(r, 5.0) == "c"
    assert pc.choose(r, 10.0) == "b"
    assert pc.choose({"b": r["b"]}, 5.0) == "b"  # nothing is quiet enough: the gate has to block it


def test_live_check_skips_minutes_without_baseline():
    from cg_batch.jobs.compare_pump_models import live_check

    class Always:
        def predict_proba(self, x):
            return np.ones((len(x), 2))

    rows = gold_rows(days=2)
    rows.loc[rows["window_start_ts_us"] < DAY0 + pc.DAY_US, "baseline_volume_usd"] = np.nan
    r = {"m": {"threshold": 0.5}}
    pool = {"m": pc.Candidate(("volume_z",), None)}
    info = live_check({"m": Always()}, pool, r, rows)
    assert info["live_days"] == 1 and info["live_scored_minutes"] < info["live_minutes"]
    assert 20 <= r["m"]["live_per_day"] <= 24  # one alert per hour is all the cooldown lets through
    empty = {"m": {"threshold": 0.5}}
    assert live_check({"m": Always()}, pool, empty, pd.DataFrame())["live_days"] == 0
    assert "live_per_day" not in empty["m"]


def test_the_job_runs_without_the_detector_package(tmp_path):
    """The training image has batch/src, ml/src and libs/common only."""
    pytest.importorskip("sklearn")
    pytest.importorskip("xgboost")
    code = (
        "import sys; sys.modules['detector'] = None\n"
        "from cg_batch.jobs.compare_pump_models import main\n"
        "main(['--data', sys.argv[1], '--local', '--n-jobs', '1'])"
    )
    gold = gold_rows(days=3)
    gold.to_parquet(tmp_path / "features.parquet")
    start = DAY0 + pc.DAY_US
    (tmp_path / "ground_truth.csv").write_text(
        "event_id,symbol,exchange,quote,start_ts_us,has_trade_data\n"
        f"e1,GTO-BTC,binance,BTC,{start},true\n"
    )
    env = os.environ | {"PYTHONPATH": os.pathsep.join(p for p in sys.path if p)}
    run = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path)], env=env, capture_output=True, text=True
    )
    assert "need at least 10 event days to compare models, got 1" in run.stderr, run.stderr


def test_spark_gbt_fits_the_classifier_interface(spark):
    from cg_batch.jobs.compare_pump_models import SparkGBT

    rng = np.random.default_rng(0)
    x = pd.DataFrame({"a": rng.normal(size=300), "b": rng.normal(size=300)})
    y = (x["a"] > 1).to_numpy().astype(int)
    x.loc[::7, "b"] = np.nan  # imputed inside the pipeline
    p = SparkGBT(spark, {"max_iter": 3, "max_depth": 2}).fit(x, y).predict_proba(x)
    assert p.shape == (300, 2) and p[y == 1, 1].min() > p[y == 0, 1].max()
