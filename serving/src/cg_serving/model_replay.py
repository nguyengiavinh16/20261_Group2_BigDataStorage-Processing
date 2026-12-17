"""MLS-08/09 adapter: saved models → replay scores and contract-valid model alerts.

Inference happens once while preparing a replay. HTTP handlers only read saved results.
No Kafka/live detector changes are made here.
"""

from __future__ import annotations

import json
import math
import uuid
from dataclasses import dataclass

from cryptoguard_common.contracts import validate
from cryptoguard_common.features import severity
from cryptoguard_common.timeutil import us_to_iso


@dataclass
class ModelBundle:
    scorer: object
    forest: object
    report: dict
    run_id: str


def load_bundle(tracking_uri: str, name: str, version: str | None = None) -> ModelBundle:
    """Pin a registered version and read both models from the same training run."""
    import mlflow.sklearn

    from cg_ml.scoring import MlflowSource

    source = MlflowSource(tracking_uri, name=name)
    version = version or source.latest_version()
    if version is None:
        raise ValueError(f"no registered version of {name}")
    scorer = source.load(str(version))
    client = source._client()
    run_id = client.get_model_version(name, str(version)).run_id
    if not run_id:
        raise ValueError("registered model has no training run")
    path = client.download_artifacts(run_id, "training_report.json")
    with open(path, encoding="utf-8") as stream:
        report = json.load(stream)
    if scorer.threshold is None:
        raise ValueError("registered XGBoost model has no alert threshold")
    forest = mlflow.sklearn.load_model(f"runs:/{run_id}/isolation_forest")
    return ModelBundle(scorer, forest, report, run_id)


def select_records(records: list[dict], report: dict) -> list[dict]:
    """Use the stored training cohort; a one-day demo never scores unrelated dates/assets."""
    from cg_serving.queries import SYMBOL_RE

    symbols = set(report.get("training_symbols", []))
    if not symbols:
        # Compatibility with already registered MLS-08 runs: canonical event ids start with symbol.
        for split in report.get("splits", {}).values():
            for event_id in split["events"]:
                symbol = event_id.split(":", 1)[0]
                if SYMBOL_RE.fullmatch(symbol):
                    symbols.add(symbol)
    if not symbols:
        raise ValueError("training report is missing its symbol cohort")
    day = report.get("event_date_utc")
    if report.get("evaluation_mode") == "single_day_demo" and not day:
        raise ValueError("one-day model is missing its UTC event date")
    return [
        r
        for r in records
        if r["symbol"] in symbols
        and r["exchange"] == report["exchange"]
        and r["window_seconds"] == 60
        and r["is_complete"]
        and (day is None or us_to_iso(r["window_start_ts_us"])[:10] == day)
    ]


def build_predictions(
    records: list[dict],
    probabilities,
    forest_scores,
    *,
    model_version: str,
    xgb_threshold: float,
    forest_threshold: float,
    evaluation_mode: str,
) -> tuple[list[dict], list[dict]]:
    """Pure mapping. IF scores remain raw anomaly scores, never presented as probabilities."""
    if not 0 < xgb_threshold < 1 or not math.isfinite(forest_threshold):
        raise ValueError("invalid saved model thresholds")
    scores, alerts = [], []
    for record, probability, anomaly in zip(records, probabilities, forest_scores, strict=True):
        validate(record, "symbol_features_1m.v1")
        run_id = record.get("replay_run_id")
        if not run_id:
            raise ValueError("model replay requires replay_run_id")
        probability, anomaly = float(probability), float(anomaly)
        if (
            not math.isfinite(probability)
            or not 0 <= probability <= 1
            or not math.isfinite(anomaly)
        ):
            raise ValueError("model returned a nonfinite or out-of-range score")
        score = {
            "replay_run_id": run_id,
            "model_version": model_version,
            "symbol": record["symbol"],
            "exchange": record["exchange"],
            "window_start_ts_us": record["window_start_ts_us"],
            "window_end_ts_us": record["window_end_ts_us"],
            "xgboost_score": probability,
            "xgboost_threshold": xgb_threshold,
            "xgboost_high": probability >= xgb_threshold,
            "isolation_forest_score": anomaly,
            "isolation_forest_threshold": forest_threshold,
            "isolation_forest_high": anomaly >= forest_threshold,
            "evaluation_mode": evaluation_mode,
        }
        scores.append(score)
        if not score["xgboost_high"]:
            continue
        evidence = {
            k: record.get(k)
            for k in (
                "trade_count",
                "volume_usd",
                "baseline_volume_usd",
                "volume_z",
                "open",
                "close",
                "price_change_pct",
                "taker_buy_ratio",
                "is_complete",
            )
        }
        evidence.update(
            ml_evaluation_mode=evaluation_mode,
            ml_evaluation_scope="in_sample_diagnostic"
            if evaluation_mode == "single_day_demo"
            else "model_inference",
            xgboost_score=probability,
            xgboost_threshold=xgb_threshold,
            isolation_forest_score=anomaly,
            isolation_forest_threshold=forest_threshold,
        )
        alert = {
            "schema_version": "1.0",
            "alert_id": str(uuid.uuid4()),
            "case_id": f"{record['symbol']}:{record['exchange']}:{record['window_start_ts_us']}",
            "alert_type": "PUMP_SUSPECTED",
            "symbol": record["symbol"],
            "exchange": record["exchange"],
            "window_start_ts_us": record["window_start_ts_us"],
            "window_end_ts_us": record["window_end_ts_us"],
            "detected_at_ts_us": record["window_end_ts_us"],
            "risk_score": probability,
            "severity": severity(probability),
            "reasons": [
                {
                    "code": "MODEL_SCORE_HIGH",
                    "value": probability,
                    "threshold": xgb_threshold,
                    "description": "XGBoost demo: score on data used during fitting"
                    if evaluation_mode == "single_day_demo"
                    else "XGBoost model score",
                }
            ],
            "evidence": evidence,
            "rule_version": "mls08-xgboost",
            "model_version": model_version,
            "replay_run_id": run_id,
        }
        validate(alert, "alert.v1")
        alerts.append(alert)
    return scores, alerts


def score_replay(records: list[dict], bundle: ModelBundle) -> tuple[list[dict], list[dict], dict]:
    import pandas as pd

    from cg_ml.training.models import score_isolation_forest

    selected = select_records(records, bundle.report)
    if not selected:
        raise ValueError("no replay feature windows match the registered model cohort")
    probabilities = [s.probability for s in bundle.scorer.score_many(selected)]
    anomalies = score_isolation_forest(bundle.forest, pd.DataFrame(selected))
    threshold = bundle.report["results"]["isolation_forest"]["threshold"]
    mode = bundle.report.get("evaluation_mode", "event_time_holdout")
    scores, alerts = build_predictions(
        selected,
        probabilities,
        anomalies,
        model_version=bundle.scorer.model_version,
        xgb_threshold=bundle.scorer.threshold,
        forest_threshold=threshold,
        evaluation_mode=mode,
    )
    metadata = {
        "status": "ready",
        "model_version": bundle.scorer.model_version,
        "training_run_id": bundle.run_id,
        "evaluation_mode": mode,
        "conclusive": bundle.report.get("conclusive", False),
        "event_date_utc": bundle.report.get("event_date_utc"),
        "symbols": sorted({r["symbol"] for r in selected}),
        "scored_windows": len(scores),
        "xgboost_alerts": len(alerts),
        "isolation_forest_high_windows": sum(s["isolation_forest_high"] for s in scores),
        "xgboost_threshold": bundle.scorer.threshold,
        "isolation_forest_threshold": threshold,
        "training_metrics": bundle.report["results"],
        "feature_importance": bundle.report.get("shap_mean_abs", {}),
        "exchange": bundle.report["exchange"],
        "training_source_run_id": bundle.report.get("replay_run_id"),
        "splits": bundle.report.get("splits", {}),
        "evaluation_params": bundle.report.get("evaluation_params", {}),
        "warnings": bundle.report.get("warnings", []),
        "feature_columns": bundle.report.get("feature_columns", []),
    }
    return scores, alerts, metadata


def group_alerts(alerts: list[dict], case_merge_minutes: int) -> list[dict]:
    """Group rule and model detections on one event-time timeline without changing rule logic."""
    from detector.cases import CaseTracker

    tracker = CaseTracker(case_merge_minutes)
    result = []
    for alert in sorted(alerts, key=lambda a: (a["window_start_ts_us"], a["alert_id"])):
        case_id = tracker.assign(
            alert["symbol"],
            alert["exchange"],
            alert["window_start_ts_us"],
            alert["window_end_ts_us"],
            alert["alert_type"],
        )
        grouped = {**alert, "case_id": case_id}
        validate(grouped, "alert.v1")
        result.append(grouped)
    return result


def store_model_results(db, run_id: str, scores: list[dict], metadata: dict) -> None:
    if any(score["replay_run_id"] != run_id for score in scores):
        raise ValueError("model scores must belong to the selected replay run")
    db["model_scores_replay"].delete_many({"replay_run_id": run_id})
    for score in scores:
        key = f"{run_id}|{score['model_version']}|{score['symbol']}|{score['exchange']}|{score['window_start_ts_us']}"
        db["model_scores_replay"].replace_one({"_id": key}, {**score, "_id": key}, upsert=True)
    db["model_runs"].replace_one(
        {"_id": run_id}, {**metadata, "replay_run_id": run_id, "_id": run_id}, upsert=True
    )


def publish_replay_scores(db, run_id: str, bundle: ModelBundle, *, max_windows: int) -> dict:
    """Prepare saved scores for the normal Mongo-backed API, without changing detector alerts."""
    from cg_serving.queries import to_api
    from cg_serving.repo import Repo

    if max_windows < 1:
        raise ValueError("max_windows must be positive")
    repo = Repo(db, mode="replay", run_id=run_id)
    rows = repo.market_rows({"window_seconds": 60}, max_windows + 1)
    if len(rows) > max_windows:
        raise ValueError("replay exceeds model_max_windows; use a smaller local replay run")
    scores, _, metadata = score_replay([to_api(r) for r in rows], bundle)
    store_model_results(db, run_id, scores, metadata)
    return metadata


def main(argv=None) -> None:
    import argparse

    from pymongo import MongoClient

    from cg_serving.settings import settings
    from cryptoguard_common.config import load_config

    parser = argparse.ArgumentParser(
        description="Publish MLS-08 scores for an existing Mongo replay"
    )
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    cfg, options = load_config(), settings()
    bundle = load_bundle(
        options["local_model_tracking_uri"],
        options["local_model_name"],
        options["local_model_version"],
    )
    with MongoClient(cfg["mongo"]["uri"], serverSelectionTimeoutMS=3000) as client:
        metadata = publish_replay_scores(
            client[cfg["mongo"]["db"]],
            args.run_id,
            bundle,
            max_windows=options["model_max_windows"],
        )
    print(json.dumps(metadata, ensure_ascii=False, allow_nan=False))


if __name__ == "__main__":
    main()
