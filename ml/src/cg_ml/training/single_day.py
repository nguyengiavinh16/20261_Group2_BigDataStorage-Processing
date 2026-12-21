"""One-day MLS-08 demo: unsupervised holdout and supervised in-sample diagnostics."""

import numpy as np

from cg_ml.training import dataset as ds
from cg_ml.training import models as m
from cryptoguard_common.timeutil import us_to_iso


def run(rows, events, *, rule: dict, options: dict):
    plan = ds.single_day_plan(
        rows,
        events,
        min_normal_rows=options["single_day_min_normal_rows"],
        guard_minutes=options["single_day_normal_guard_minutes"],
    )
    xgb_threshold = float(options["single_day_xgb_threshold"])
    quantile = float(options["forest_threshold_quantile"])
    if not 0 < xgb_threshold < 1 or not 0 < quantile < 1:
        raise ValueError("XGBoost threshold and forest quantile must be between 0 and 1")
    xgb = m.fit_xgboost(plan.supervised_fit)
    forest = m.fit_isolation_forest(plan.normal_train.rows)
    forest_threshold = float(
        np.quantile(m.score_isolation_forest(forest, plan.normal_train.rows), quantile)
    )
    diagnostic = plan.diagnostic
    xgb_scores = m.score_xgboost(xgb, diagnostic.rows)
    forest_scores = m.score_isolation_forest(forest, diagnostic.rows)
    results = {
        "xgboost": {
            **m.event_metrics(m.to_alerts(diagnostic.rows, xgb_scores, xgb_threshold), diagnostic),
            "threshold": xgb_threshold,
            "threshold_source": "configured_fixed_probability",
            "pr_auc": m.pr_auc(diagnostic, xgb_scores),
            "evaluation_scope": "in_sample_diagnostic",
            "independent_test_events": 0,
        },
        "isolation_forest": {
            **m.event_metrics(
                m.to_alerts(diagnostic.rows, forest_scores, forest_threshold), diagnostic
            ),
            "threshold": forest_threshold,
            "threshold_source": "pre_event_normal_quantile",
            "pr_auc": m.pr_auc(diagnostic, forest_scores),
            "evaluation_scope": "pre_event_normal_to_unseen_event_interval",
        },
        rule["version"]: {
            **m.event_metrics(m.rule_alerts(diagnostic.rows, rule), diagnostic),
            "evaluation_scope": "event_day_diagnostic",
        },
    }
    splits = {
        s.name: {
            "rows": len(s.rows),
            "positive_rows": int(ds.label_rows(s.rows, s.events).sum()),
            "events": [e.event_id for e in s.events],
        }
        for s in (plan.normal_train, plan.supervised_fit, diagnostic)
    }
    report = {
        "evaluation_mode": "single_day_demo",
        "data_scope": "event_utc_day_only",
        "event_date_utc": us_to_iso(events[0].start_ts_us)[:10],
        "training_symbols": sorted({e.symbol for e in events}),
        "evaluation_params": {"before_minutes": 10, "after_minutes": 30, "clock": "event_time"},
        "feature_columns": list(ds.FEATURE_COLUMNS),
        "splits": splits,
        "results": results,
        "shap_mean_abs": m.feature_contributions(xgb, diagnostic.rows),
        "conclusive": False,
        "independent_test_events": 0,
        "warnings": [
            "Only one pump event day: this run is a demo, not an independent model evaluation.",
            "XGBoost saw the diagnostic pump during fitting; its metrics are in-sample.",
            "IsolationForest trained only on same-day, same-symbol normal windows before the event; one held-out event interval is inconclusive.",
            "Demo models are registered separately as cg-pump-model-demo; the standard registry model is unchanged.",
        ],
    }
    return report, xgb, forest
