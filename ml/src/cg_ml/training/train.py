"""Train IsolationForest + XGBoost on Gold features, compare with the rule, register in MLflow (MLS-08).

    PYTHONPATH=ml/src:streaming/detector/src python -m cg_ml.training.train \\
        --features data/tmp/gold_features.parquet --events data/tmp/pump_cases.csv

--events accepts an export of gold.pump_cases or ml/evaluation/pump_events_candidates.csv.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

from cg_ml.evaluation.events import REQUIRED_COLUMNS, EventSet, select_events
from cg_ml.provenance import git_info
from cg_ml.training import dataset as ds
from cg_ml.training import models as m
from cg_ml.training.provenance import add_input_options, select_input
from cg_ml.training.settings import load_training_config
from cryptoguard_common.config import load_config
from cryptoguard_common.reference import USD_QUOTES

log = logging.getLogger("cg.train")
MODEL_NAME = "cg-pump-model"
DEMO_MODEL_NAME = "cg-pump-model-demo"


def load_event_set(path: Path, usd_symbols: frozenset[str] | None = None) -> EventSet:
    """Both CSV layouts → the protocol's inclusion rules (events.select_events)."""
    return select_events(read_event_rows(path), usd_symbols)


def read_event_rows(path: Path) -> list[dict]:
    if not path.is_file():
        raise FileNotFoundError(
            f"{path}: use cg_ml.training.local_export to create training inputs"
        )
    if path.suffix == ".parquet":
        rows = pd.read_parquet(path).to_dict("records")
    else:
        with path.open(newline="", encoding="utf-8-sig") as f:
            rows = [r for r in csv.DictReader(f) if any((v or "").strip() for v in r.values())]
        rows = [{k: v.strip() if isinstance(v, str) else v for k, v in row.items()} for row in rows]
    for r in rows:
        r.setdefault("event_id", r.get("pump_id"))
        r.setdefault("start_ts_us", r.get("announce_ts_us"))
        r.setdefault("quote", r["symbol"].split("-")[-1])
        if any(r.get(k) is None for k in REQUIRED_COLUMNS):
            raise ValueError(f"{path}: missing required event fields")
    return rows


def read_features(path: Path) -> pd.DataFrame:
    if not path.is_file():
        raise FileNotFoundError(
            f"{path}: use cg_ml.training.local_export to create training inputs"
        )
    return (
        pd.read_csv(path, dtype={"schema_version": str})
        if path.suffix == ".csv"
        else pd.read_parquet(path)
    )


def run(
    features: pd.DataFrame,
    event_set: EventSet,
    *,
    rule: dict,
    exchange: str = "binance",
    split_mode: str = "auto",
    n_jobs: int = -1,
    splitter=ds.time_split,
):
    """Returns (report, xgboost model, isolation forest)."""
    if "source" in features.columns:
        features = features.loc[features.source == "binance_vision"]
    rows = ds.prepare(features, exchange)
    if rows.empty:
        raise ValueError(f"no complete 60 s windows for exchange={exchange}")
    if rows["volume_z"].isna().all():
        raise ValueError("volume_z is null on every row: Gold baselines are not applied (BAT-05)")
    wanted = [e for e in event_set.events if e.exchange == exchange]
    events = ds.usable_events(rows, wanted)
    if split_mode not in {"auto", "event_time", "single_day_demo"}:
        raise ValueError(f"unknown split_mode: {split_mode}")
    if not events:
        raise ValueError("no usable pump event with feature rows")
    event_days = {e.start_ts_us // ds.DAY_US for e in events}
    if split_mode == "single_day_demo" or (split_mode == "auto" and len(event_days) == 1):
        from cg_ml.training.single_day import run as run_single_day

        report, xgb, forest = run_single_day(
            rows, events, rule=rule, options=load_training_config()
        )
        used = {e.event_id for e in events}
        report.update(
            exchange=exchange,
            events_rejected=[[r.event_id, r.reason] for r in event_set.rejected]
            + [[e.event_id, "no_feature_rows"] for e in wanted if e.event_id not in used],
            registered_model_name=DEMO_MODEL_NAME,
        )
        return report, xgb, forest
    splits = splitter(rows, events)
    train, val, test = splits["train"], splits["val"], splits["test"]
    for split in splits.values():
        labels = ds.label_rows(split.rows, split.events)
        if labels.nunique() != 2:
            raise ValueError(f"{split.name} split needs both positive and negative windows")

    xgb = m.fit_xgboost(train, n_jobs=n_jobs)
    xgb_threshold = m.pick_threshold(val, m.score_xgboost(xgb, val.rows))
    forest = m.fit_isolation_forest(train.rows, n_jobs=n_jobs)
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
    for name, model in m.fit_comparison_models(train, n_jobs=n_jobs).items():
        threshold = m.pick_threshold(val, m.score_xgboost(model, val.rows))
        scores = m.score_xgboost(model, test.rows)
        results[name] = {
            **m.event_metrics(m.to_alerts(test.rows, scores, threshold), test),
            "threshold": threshold,
            "pr_auc": m.pr_auc(test, scores),
        }
    used = {e.event_id for e in events}
    report = {
        "evaluation_mode": "event_time_holdout",
        "evaluation_params": {"before_minutes": 10, "after_minutes": 30, "clock": "event_time"},
        "exchange": exchange,
        "feature_columns": list(ds.FEATURE_COLUMNS),
        "splits": {
            name: {
                "rows": len(s.rows),
                "positive_rows": int(ds.label_rows(s.rows, s.events).sum()),
                "events": [e.event_id for e in s.events],
                "start_ts_us": int(s.rows.window_start_ts_us.min()),
                "end_ts_us": int(s.rows.window_end_ts_us.max()),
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


def log_to_mlflow(
    report: dict, xgb, forest, cfg: dict, *, register: bool = True, run_tags: dict | None = None
) -> None:
    import mlflow
    import mlflow.sklearn
    import mlflow.xgboost

    mlflow.set_tracking_uri(cfg["mlflow"]["tracking_uri"])
    mlflow.set_experiment(cfg["mlflow"]["experiment"])
    mode = report.get("evaluation_mode", "event_time_holdout")
    registered_name = DEMO_MODEL_NAME if mode == "single_day_demo" else MODEL_NAME
    with mlflow.start_run(run_name=f"train-pump-model-{mode}"):
        mlflow.set_tags(
            {
                "evaluation_mode": mode,
                "conclusive": str(report.get("conclusive", False)).lower(),
                **(run_tags or {}),
            }
        )
        mlflow.log_params(
            {
                "exchange": report["exchange"],
                "evaluation_mode": mode,
                "xgb_evaluation_scope": report["results"]["xgboost"].get(
                    "evaluation_scope", "event_time_holdout"
                ),
                "replay_run_id": report.get("replay_run_id", "unit-test-synthetic"),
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
            xgb.get_booster(),
            "model",
            registered_model_name=registered_name if register else None,
            model_format="json",
        )
        mlflow.set_tag("retraining_artifacts_complete", "true")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Train pump models (MLS-08)")
    parser.add_argument("--features", required=True, type=Path, help="parquet or csv")
    events = parser.add_mutually_exclusive_group()
    events.add_argument("--events", type=Path, help="required for historical training")
    events.add_argument("--dataset-dir", type=Path)
    add_input_options(parser)
    parser.add_argument("--exchange", default="binance")
    parser.add_argument("--out", type=Path, default=Path("data/notebook-outputs/training.json"))
    parser.add_argument("--no-mlflow", action="store_true")
    parser.add_argument("--register", choices=["auto", "always", "never"], default="auto")
    from cg_ml.training import case_study as cs

    cs.add_model_arguments(parser)
    parser.add_argument(
        "--split-mode",
        choices=["auto", "event_time", "single_day_demo"],
        default="auto",
        help="auto uses a labelled single-day demo for one event day; event_time requires >=3",
    )
    parser.add_argument(
        "--run-id", default="training-local", help="provenance of this exported feature run"
    )
    args = parser.parse_args(argv)
    cs.validate_arguments(parser, args)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    cfg = load_config()
    package = None
    if args.dataset_dir:
        from cg_ml.training.dataset_links import load_package

        args.events, package = load_package(args.dataset_dir, cfg)
    if args.model == "isolation-forest":
        if not args.events:
            parser.error("--events or --dataset-dir is required for an IsolationForest case study")
        features = read_features(args.features)
        report, forest, scores = cs.run(
            features,
            read_event_rows(args.events),
            symbol=args.symbol,
            event_id=args.event_id,
            exchange=args.exchange,
            budget=cfg["data_budget"],
            settings=cs.options(cfg),
            rule=cfg["detector"]["pump_rule"],
        )
        cs.save(
            report, forest, scores, args.out, {"features": args.features, "events": args.events}
        )
        if not args.no_mlflow:
            cs.log_to_mlflow(report, forest, cfg, args.out)
        return
    try:
        features, source, counts = select_input(read_features(args.features), args)
    except ValueError as exc:
        parser.error(str(exc))
    log.info("selected source=%s, available=%s", source, counts)
    if source == "live":
        from cg_ml.training.live import run_live

        if args.split_mode != "auto":
            parser.error("live data supports only --split-mode auto (anomaly diagnostics)")
        run_live(features, args, counts, load_training_config())
        return
    if not args.events:
        parser.error("--events is required for historical training")
    usd = ds.usd_symbols(ds.prepare(features, args.exchange))
    event_set = load_event_set(args.events, usd_symbols=usd)
    report, xgb, forest = run(
        features,
        event_set,
        rule=cfg["detector"]["pump_rule"],
        exchange=args.exchange,
        split_mode=args.split_mode,
    )
    report["source"] = source
    report["input_counts"] = counts
    report["replay_run_id"] = args.run_id
    report["git"] = git_info()
    if package is not None:
        report["dataset_package"] = package
    report["input_sha256"] = {
        str(path): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in (args.features, args.events)
    }
    # events whose quote is not USD but whose Gold rows carry converted USD volume (rule 2, training)
    report["events_via_usd_conversion"] = sorted(
        e.event_id for e in event_set.events if e.symbol.split("-")[-1] not in USD_QUOTES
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
        log.warning("results are NOT conclusive (mode=%s)", report["evaluation_mode"])
    for warning in report.get("warnings", []):
        log.warning(warning)
    if not args.no_mlflow:
        register = args.register == "always" or (
            args.register == "auto"
            and (report["conclusive"] or report["evaluation_mode"] == "single_day_demo")
        )
        log_to_mlflow(report, xgb, forest, cfg, register=register)  # failures must fail the run


if __name__ == "__main__":
    main()
