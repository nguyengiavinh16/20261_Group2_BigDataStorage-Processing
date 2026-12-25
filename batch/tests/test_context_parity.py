"""The detector's look-back features equal R4's batch ones (cg_ml.scoring.context_vector vs pump_model.context_features).

cg-pump-model-gold is trained on the batch numbers and scored online by the detector, so any drift between the
two would silently change every live score.
"""

import numpy as np
import pandas as pd
import pytest

from cg_batch import pump_model as pm
from cg_ml import scoring
from detector import model_context

DAY0 = 1_577_836_800_000_000  # 2020-01-01T00:00Z


def rows(days=2, seed=0, share=0.5):
    """One symbol's minutes with quiet gaps, a skipped day, missing USD volume and incomplete windows."""
    rng = np.random.default_rng(seed)
    minutes = np.flatnonzero(rng.random(days * 1440) < share)
    minutes = np.r_[
        0, minutes[minutes > 0]
    ]  # the first loaded minute is 00:00, as in the batch run
    n = len(minutes)
    close = 1 + np.cumsum(rng.normal(0, 0.01, n))
    volume = rng.random(n) * 1000
    volume[rng.random(n) < 0.02] = np.nan  # BTC-quoted minute without a USD price
    start = DAY0 + minutes * pm.MINUTE_US
    complete = rng.random(n) > 0.03
    complete[0] = True
    return pd.DataFrame(
        {
            "symbol": "GTO-BTC",
            "exchange": "binance",
            "window_seconds": 60,
            "window_start_ts_us": start,
            "window_end_ts_us": start + pm.MINUTE_US,
            "is_complete": complete,
            "trade_count": rng.integers(1, 50, n),
            "volume_usd": volume,
            "open": close * 0.99,
            "high": close * (1 + rng.random(n) * 0.03),
            "low": close * 0.98,
            "close": close,
            "vwap": close,
            "price_change_pct": 1.0,
            "taker_buy_ratio": 0.5,
            "volume_z": rng.normal(size=n),
            "baseline_volume_usd": np.where(rng.random(n) < 0.05, np.nan, 100.0),
        }
    )


def batch(gold: pd.DataFrame) -> pd.DataFrame:
    """What R4's scoring computes: complete windows only (dataset.prepare), then the look-back."""
    from cg_ml.training.dataset import prepare

    prepared = prepare(gold, "binance")
    return prepared, pm.context_features(prepared)


def assert_same(expected: pd.DataFrame, got: list[list[float]]):
    got = np.asarray(got, dtype="float32")
    want = expected[list(scoring.CONTEXT_FEATURES)].to_numpy("float32")
    assert got.shape == want.shape
    np.testing.assert_array_equal(np.isnan(got), np.isnan(want))
    np.testing.assert_allclose(got[~np.isnan(got)], want[~np.isnan(want)], rtol=2e-5, atol=1e-5)


def test_same_names_and_order():
    assert scoring.CONTEXT_FEATURES == pm.CONTEXT_FEATURES


@pytest.mark.parametrize("seed,share", [(0, 0.5), (1, 0.05), (2, 0.95)])
def test_streaming_state_equals_batch(seed, share):
    """Minute by minute through the detector's state, as DetectCases does it."""
    gold = rows(seed=seed, share=share)
    prepared, expected = batch(gold)
    state, got = None, {}
    for record in gold.to_dict("records"):
        state = model_context.observe(state, record, model_context.KEEP_MINUTES)
        context = model_context.context_of(state, record)
        if context is not None:
            got[record["window_start_ts_us"]] = context
    assert set(got) == set(prepared["window_start_ts_us"])  # incomplete minutes are not scored
    assert_same(expected, [got[t] for t in prepared["window_start_ts_us"]])


def test_skipped_day_starts_a_new_run():
    gold = rows(days=4, seed=3)
    day = gold["window_start_ts_us"] // pm.DAY_US - DAY0 // pm.DAY_US
    gold = gold[day != 1]  # day 2 begins a new run in both codes
    first_of_run = gold[day.loc[gold.index] == 2].index[0]
    gold.loc[first_of_run, ["window_start_ts_us", "is_complete"]] = [
        DAY0 + 2 * pm.DAY_US,
        True,
    ]
    gold["window_end_ts_us"] = gold["window_start_ts_us"] + pm.MINUTE_US
    prepared, expected = batch(gold)
    state, got = None, []
    for record in prepared.to_dict("records"):
        state = model_context.observe(state, record, model_context.KEEP_MINUTES)
        got.append(model_context.context_of(state, record))
    assert_same(expected, got)


def test_scores_equal_batch_scoring(tmp_path):
    """End to end: a booster on the 18 features scores the same online and through PumpModel.score."""
    xgb = pytest.importorskip("xgboost")
    import json

    gold = rows(seed=4)
    prepared, context = batch(gold)
    from cg_ml.training.dataset import build_features

    x = build_features(prepared).join(context)[
        [*scoring.FEATURE_COLUMNS, *scoring.CONTEXT_FEATURES]
    ]
    y = (np.random.default_rng(0).random(len(x)) < 0.1).astype(int)
    booster = xgb.train(
        {"objective": "binary:logistic", "max_depth": 3}, xgb.DMatrix(x, y), num_boost_round=20
    )
    booster.save_model(tmp_path / "m.json")
    features = [*scoring.FEATURE_COLUMNS, *scoring.CONTEXT_FEATURES]
    (tmp_path / "d.json").write_text(
        json.dumps({"features": features, "threshold": 0.5, "cooldown_minutes": 60})
    )
    offline = pm.PumpModel.load(tmp_path / "m.json", tmp_path / "d.json").score(gold)
    online = scoring.PumpScorer(booster, "cg-pump-model-gold/1", 0.5, features, 60)
    assert online.needs_context
    state, scores = None, []
    for record in prepared.to_dict("records"):
        state = model_context.observe(state, record, model_context.KEEP_MINUTES)
        scores.append(online.score(record, model_context.context_of(state, record)).probability)
    np.testing.assert_allclose(scores, offline["score"].to_numpy(float), rtol=1e-5, atol=1e-6)
