"""Train IsolationForest + XGBoost on Gold features, compare with the rule, register in MLflow (MLS-08).

    PYTHONPATH=ml/src:streaming/detector/src python -m cg_ml.training.train \\
        --features data/tmp/gold_features.parquet --events data/tmp/pump_cases.csv

--events accepts an export of gold.pump_cases or ml/evaluation/pump_events_candidates.csv.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

from cg_ml.evaluation.events import EventSet, select_events
from cg_ml.training import dataset as ds
from cg_ml.training import models as m
from cryptoguard_common.config import load_config

log = logging.getLogger("cg.train")
MODEL_NAME = "cg-pump-model"


def load_event_set(path: Path) -> EventSet:
    """Both CSV layouts → the protocol's inclusion rules (events.select_events)."""
    with path.open(newline="", encoding="utf-8") as f:
        rows = [r for r in csv.DictReader(f) if any((v or "").strip() for v in r.values())]
    for r in rows:
        r.setdefault("event_id", r.get("pump_id"))
        r.setdefault("start_ts_us", r.get("announce_ts_us"))
        r.setdefault("quote", r["symbol"].split("-")[-1])
    return select_events(rows)


def read_features(path: Path) -> pd.DataFrame:
    return pd.read_csv(path) if path.suffix == ".csv" else pd.read_parquet(path)


def run(features: pd.DataFrame, event_set: EventSet, *, rule: dict, exchange: str = "binance"):
    """Returns (report, xgboost model, isolation forest)."""
    rows = ds.prepare(features, exchange)
    if rows.empty:
        raise ValueError(f"no complete 60 s windows for exchange={exchange}")
    if rows["volume_z"].isna().all():
        raise ValueError("volume_z is null on every row: Gold baselines are not applied (BAT-05)")
    wanted = [e for e in event_set.events if e.exchange == exchange]
    events = ds.usable_events(rows, wanted)
    splits = ds.time_split(rows, events)
    train, val, test = splits["train"], splits["val"], splits["test"]

    xgb = m.fit_xgboost(train)
    xgb_threshold = m.pick_threshold(val, m.score_xgboost(xgb, val.rows))
    forest = m.fit_isolation_forest(train.rows)
    # no labels for the unsupervised baseline: flag the top 0.1% of training scores
    forest_threshold = float(np.quantile(m.score_isolation_forest(forest, train.rows), 0.999))

    xgb_scores = m.score_xgboost(xgb, test.rows)
    forest_scores = m.score_isolation_forest(forest, test.rows)
    results = {
        "xgboost": {
            **m.event_metrics(m.to_alerts(test.rows, xgb_scores, xgb_threshold), test),
            "threshold": xgb_threshold,
            "pr_auc": m.pr_auc(test, xgb_scores),
        },
        "isolation_forest": {
            **m.event_metrics(m.to_alerts(test.rows, forest_scores, forest_threshold), test),
            "threshold": forest_threshold,
            "pr_auc": m.pr_auc(test, forest_scores),
        },
        rule["version"]: m.event_metrics(m.rule_alerts(test.rows, rule), test),
    }
    used = {e.event_id for e in events}
    report = {
        "exchange": exchange,
        "feature_columns": list(ds.FEATURE_COLUMNS),
        "splits": {
            name: {
                "rows": len(s.rows),
                "positive_rows": int(ds.label_rows(s.rows, s.events).sum()),
                "events": [e.event_id for e in s.events],
            }
            for name, s in splits.items()
        },
        "events_rejected": [[r.event_id, r.reason] for r in event_set.rejected]
        + [[e.event_id, "no_feature_rows"] for e in wanted if e.event_id not in used],
        "results": results,
        "shap_mean_abs": m.feature_contributions(xgb, test.rows),
        "conclusive": len(test.events) >= 5,
    }
    return report, xgb, forest


def log_to_mlflow(report: dict, xgb, forest, cfg: dict) -> None:
    import mlflow
    import mlflow.sklearn
    import mlflow.xgboost

    mlflow.set_tracking_uri(cfg["mlflow"]["tracking_uri"])
    mlflow.set_experiment(cfg["mlflow"]["experiment"])
    with mlflow.start_run(run_name="train-pump-model"):
        mlflow.log_params(
            {
                "exchange": report["exchange"],
                "features": ",".join(report["feature_columns"]),
                "xgb_threshold": report["results"]["xgboost"]["threshold"],
                "scale_pos_weight": xgb.get_params()["scale_pos_weight"],
                **{f"n_events_{k}": len(v["events"]) for k, v in report["splits"].items()},
            }
        )
        for name, res in report["results"].items():
            mlflow.log_metrics(
                {f"{name}/{k}": float(v) for k, v in res.items() if isinstance(v, int | float)}
            )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "training_report.json"
            path.write_text(json.dumps(report, indent=2), encoding="utf-8")
            mlflow.log_artifact(str(path))
        mlflow.sklearn.log_model(forest, "isolation_forest", serialization_format="cloudpickle")
        # Booster flavour: pyfunc predict() returns the probability, not the 0/1 class.
        mlflow.xgboost.log_model(
            xgb.get_booster(), "model", registered_model_name=MODEL_NAME, model_format="json"
        )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Train pump models (MLS-08)")
    parser.add_argument("--features", required=True, type=Path, help="parquet or csv")
    parser.add_argument("--events", required=True, type=Path)
    parser.add_argument("--exchange", default="binance")
    parser.add_argument("--out", type=Path, default=Path("data/notebook-outputs/training.json"))
    parser.add_argument("--no-mlflow", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    cfg = load_config()
    report, xgb, forest = run(
        read_features(args.features),
        load_event_set(args.events),
        rule=cfg["detector"]["pump_rule"],
        exchange=args.exchange,
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    for name, res in report["results"].items():
        log.info(
            "%s recall=%.2f precision=%.2f false_alerts/day=%.2f",
            name,
            res["recall"],
            res["precision"],
            res["false_alerts_per_day"],
        )
    if not report["conclusive"]:
        log.warning("fewer than 5 test events: results are NOT conclusive")
    if not args.no_mlflow:
        log_to_mlflow(report, xgb, forest, cfg)  # a failure here must fail the run


if __name__ == "__main__":
    main()
