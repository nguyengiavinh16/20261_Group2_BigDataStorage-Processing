"""Fit, threshold and evaluate the pump models (MLS-08). Metrics come from the O6 protocol."""

from __future__ import annotations

from dataclasses import asdict

import numpy as np
import pandas as pd

from cg_ml.evaluation.metrics import evaluate, precision_at_k
from cg_ml.training.dataset import Split, build_features, label_rows
from detector.rules import evaluate_pump

SEED = 42


def fit_isolation_forest(rows: pd.DataFrame):
    """Unsupervised: labels are never seen. Higher score = more anomalous."""
    from sklearn.ensemble import IsolationForest
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import make_pipeline

    model = make_pipeline(
        SimpleImputer(strategy="median", keep_empty_features=True),
        IsolationForest(n_estimators=200, random_state=SEED, n_jobs=-1),
    )
    model.fit(build_features(rows))
    return model


def score_isolation_forest(model, rows: pd.DataFrame) -> np.ndarray:
    return -model.score_samples(build_features(rows))


def class_weight(y: pd.Series) -> float:
    pos = int(y.sum())
    if pos == 0:
        raise ValueError("training split has no positive window")
    return (len(y) - pos) / pos


def fit_xgboost(train: Split):
    from xgboost import XGBClassifier

    y = label_rows(train.rows, train.events)
    model = XGBClassifier(
        n_estimators=200,
        max_depth=3,
        learning_rate=0.05,
        subsample=0.8,
        colsample_bytree=0.8,
        min_child_weight=2,
        scale_pos_weight=class_weight(y),
        eval_metric="aucpr",
        random_state=SEED,
        n_jobs=-1,
    )
    model.fit(build_features(train.rows), y)
    return model


def score_xgboost(model, rows: pd.DataFrame) -> np.ndarray:
    return model.predict_proba(build_features(rows))[:, 1]


def to_alerts(rows: pd.DataFrame, scores, threshold: float) -> list[dict]:
    """Windows with score >= threshold, shaped like the fields metrics.evaluate reads."""
    picked = rows.assign(risk_score=np.asarray(scores, dtype=float))
    picked = picked[picked["risk_score"] >= threshold]
    cols = ["symbol", "exchange", "window_start_ts_us", "window_end_ts_us", "risk_score"]
    return [{"alert_type": "PUMP_SUSPECTED", **r} for r in picked[cols].to_dict("records")]


def rule_alerts(rows: pd.DataFrame, rule: dict) -> list[dict]:
    """The detector's own pump rule (R3) applied to the same rows."""
    scores = []
    for rec in rows.to_dict("records"):
        rec = {k: (None if pd.isna(v) else v) for k, v in rec.items()}
        hit = evaluate_pump(rec, rule) if rec["price_change_pct"] is not None else None
        scores.append(hit.risk_score if hit else -1.0)
    return to_alerts(rows, scores, 0.0)


def days_covered(rows: pd.DataFrame) -> int:
    """Number of (symbol, UTC day) pairs, the denominator of false alerts per day."""
    day = rows["window_start_ts_us"] // 86_400_000_000
    return len(set(zip(rows["symbol"], day, strict=True)))


def event_metrics(alerts: list[dict], split: Split) -> dict:
    res = asdict(evaluate(alerts, split.events, days_covered=days_covered(split.rows)))
    res["precision_at_10"] = precision_at_k(alerts, split.events, 10)
    return res


def pr_auc(split: Split, scores) -> float:
    from sklearn.metrics import average_precision_score

    return float(average_precision_score(label_rows(split.rows, split.events), scores))


def pick_threshold(val: Split, scores) -> float:
    """Best event-level F1 on VALIDATION (never on test); ties → higher threshold."""
    best_f1, best_t = -1.0, float(np.max(scores))
    for t in np.unique(np.quantile(scores, 1 - np.geomspace(0.2, 1e-4, 60))):
        m = event_metrics(to_alerts(val.rows, scores, t), val)
        denom = m["precision"] + m["recall"]
        f1 = 2 * m["precision"] * m["recall"] / denom if denom else 0.0
        if f1 >= best_f1:
            best_f1, best_t = f1, float(t)
    return best_t


def feature_contributions(model, rows: pd.DataFrame) -> dict[str, float]:
    """Mean |SHAP value| per feature (XGBoost built-in TreeSHAP, log-odds units)."""
    from xgboost import DMatrix

    x = build_features(rows)
    contrib = model.get_booster().predict(DMatrix(x), pred_contribs=True)[:, :-1]
    mean = np.abs(contrib).mean(axis=0)
    return dict(sorted(zip(x.columns, map(float, mean), strict=True), key=lambda kv: -kv[1]))
