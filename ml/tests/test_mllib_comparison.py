import numpy as np
import pandas as pd
import pytest

from cg_ml.mllib import spec
from cg_ml.mllib.comparison import comparison_options, fit_baselines
from cryptoguard_common.config import load_config


@pytest.fixture
def cohort():
    def row(i, source="binance_vision", label=0.0, matches=()):
        return {
            "domain": "live" if source == "live" else "gold",
            "symbol": "XYZ-USDT",
            "exchange": "binance",
            "window_start_ts_us": i * spec.MINUTE_US,
            "source": source,
            "label": label,
            "matches": list(matches),
            "price_change_pct": 20.0 if label == 1 else i % 5 / 10,
            "volume_z": 10.0 if label == 1 else i % 7 / 10,
        }

    train = pd.DataFrame(
        [row(i) for i in range(24)]
        + [row(i, label=1.0, matches=("pump",)) for i in range(24, 28)]
        + [row(i, "live", np.nan) for i in range(28, 38)]
        + [row(38, label=np.nan, matches=("pump",))]
    )
    test = pd.DataFrame([row(i, label=1.0 if i % 3 == 0 else 0.0) for i in range(100, 110)])
    cfg = load_config()
    options = comparison_options(cfg)
    options["xgboost"]["n_estimators"] = 5
    options["isolation_forest"]["n_estimators"] = 10
    return train, test, spec.Plan.from_config(cfg), options


def test_no_live_negative_labels_or_holdout_threshold_tuning(cohort):
    pytest.importorskip("sklearn")
    train, test, plan, options = cohort
    features = ["price_change_pct", "volume_z"]
    scores, report = fit_baselines(train, test, features, plan, options)
    assert len(scores) == len(test) and scores.xgb_probability.between(0, 1).all()
    assert report["train_rows"] == 38  # ambiguous minute excluded
    assert report["xgboost"]["train_rows"] == 28  # unreviewed live excluded
    assert report["xgboost"]["positive_weight"] == 6
    assert report["isolation_forest"]["train_rows"] == 10
    assert report["isolation_forest"]["normal_source"] == "live"
    changed = test.assign(volume_z=1e9, label=1.0)
    _, other = fit_baselines(train, changed, features, plan, options)
    assert report == other  # fit and threshold cannot depend on holdout values/labels


def test_single_class_is_only_anomaly_diagnostic(cohort):
    pytest.importorskip("sklearn")
    train, test, plan, options = cohort
    train = train.loc[~train.label.eq(1)]
    scores, report = fit_baselines(train, test, ["volume_z"], plan, options)
    assert report["xgboost"]["status"] == "skipped"
    assert scores.xgb_probability.isna().all()
    assert scores.forest_score.notna().all()


def test_comparison_rejects_overlap_and_domain_duplicates(cohort):
    pytest.importorskip("sklearn")
    train, test, plan, options = cohort
    with pytest.raises(ValueError, match="overlap"):
        fit_baselines(train, train.iloc[:2], ["volume_z"], plan, options)
    with pytest.raises(ValueError, match="duplicate"):
        fit_baselines(train, pd.concat([test, test]), ["volume_z"], plan, options)
    with pytest.raises(ValueError, match="shared feature"):
        fit_baselines(train, test, ["trade_id"], plan, options)


def test_comparison_config_overrides_preserve_other_parameters():
    options = comparison_options({"mllib": {"comparison": {"xgboost": {"n_estimators": 3}}}})
    assert options["xgboost"]["n_estimators"] == 3
    assert options["xgboost"]["max_depth"] == 3
    assert options["isolation_forest"]["random_state"] == 42
