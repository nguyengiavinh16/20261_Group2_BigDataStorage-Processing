"""Bounded sklearn/XGBoost baselines on the MLlib split; no Spark or external I/O."""

from pathlib import Path

from cg_ml.mllib import spec


def comparison_options(cfg):
    import yaml

    defaults = yaml.safe_load(
        (Path(__file__).resolve().parents[3] / "config/retraining.yaml").read_text()
    )
    overrides = cfg.get("mllib", {}).get("comparison", {})
    return {
        key: {**value, **overrides.get(key, {})}
        if isinstance(value, dict)
        else overrides.get(key, value)
        for key, value in defaults.items()
    }


def fit_baselines(train, test, features, plan, options):
    """Fit once on pre-holdout rows; labels and test values never calibrate the forest cut.

    Inputs contain derived FEATURE_COLUMNS and the exact labels/domains from MLlib.
    Unreviewed live minutes train only the normal baseline, never XGBoost negatives.
    """
    import numpy as np
    from sklearn.ensemble import IsolationForest
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import make_pipeline

    keys = ["domain", "symbol", "exchange", "window_start_ts_us"]
    if train.empty or test.empty:
        raise ValueError("comparison needs training and holdout rows")
    if not features or not set(features) <= set(spec.FEATURE_COLUMNS):
        raise ValueError("comparison requires the shared feature definition")
    if train.duplicated(keys).any() or test.duplicated(keys).any():
        raise ValueError("duplicate comparison minutes within a domain")
    if not train.merge(test[keys], on=keys).empty:
        raise ValueError("training and holdout minutes overlap")
    quantile = float(options["forest_quantile"])
    if not 0 < quantile <= 1:
        raise ValueError("invalid forest quantile")
    # Mirror fit_evaluate: discard ambiguous training minutes, prefer live normals.
    train = train.loc[train.label.notna() | train.matches.map(len).eq(0)]
    live = train.source.eq("live") & train.matches.map(len).eq(0)
    normals = train.loc[live if live.any() else train.label.eq(0)]
    if normals.empty:
        raise ValueError("no normal training windows for comparison")
    forest = make_pipeline(
        SimpleImputer(strategy="median", keep_empty_features=True),
        IsolationForest(**options["isolation_forest"]),
    ).fit(normals[features])
    forest_cut = float(np.quantile(-forest.score_samples(normals[features]), quantile))
    predictions = test[keys].copy()
    predictions["forest_score"] = -forest.score_samples(test[features])
    predictions["xgb_probability"] = np.nan
    info = {
        "features": list(features),
        "train_rows": len(train),
        "test_rows": len(test),
        "isolation_forest": {
            "status": "fit",
            "train_rows": len(normals),
            "normal_source": "live" if live.any() else "labelled_controls",
            "threshold": forest_cut,
        },
        "xgboost": {"status": "skipped", "reason": "training needs both labelled classes"},
    }
    labelled = train.loc[train.label.notna()]
    if set(labelled.label.unique()) == {0, 1}:
        from xgboost import XGBClassifier

        positives = int(labelled.label.sum())
        weight = spec.class_weight(positives, len(labelled) - positives)
        xgb = XGBClassifier(**options["xgboost"], scale_pos_weight=weight)
        xgb.fit(labelled[features], labelled.label.astype(int))
        predictions["xgb_probability"] = xgb.predict_proba(test[features])[:, 1]
        info["xgboost"] = {
            "status": "fit",
            "train_rows": len(labelled),
            "positive_rows": positives,
            "positive_weight": weight,
            "threshold": plan.threshold,
        }
    return predictions, info
