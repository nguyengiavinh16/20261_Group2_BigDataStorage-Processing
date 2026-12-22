"""Serving counters and bounded Gold/model/retraining snapshots for Prometheus."""

from __future__ import annotations

import math

from prometheus_client import CollectorRegistry, Gauge, generate_latest
from pymongo.errors import PyMongoError

from cg_serving.dashboard_metrics import snapshot_metrics

TRAINING_METRICS = (
    "recall",
    "precision",
    "precision_at_10",
    "pr_auc",
    "false_alerts_per_day",
    "median_lead_s",
    "median_delay_s",
    "n_events",
)


def _number(value) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value)


def model_snapshot_metrics(documents: list[dict], *, max_runs: int, max_features: int) -> bytes:
    """Map a bounded catalog to labelled gauges. Unknown values stay absent, not zero."""
    if max_runs < 1 or max_features < 1:
        raise ValueError("model metric limits must be positive")
    registry = CollectorRegistry()
    common = ["replay_run_id", "model_version"]

    def gauge(name, help_text, labels=common):
        return Gauge(f"cg_model_{name}", help_text, labels, registry=registry)

    info = gauge(
        "run_info",
        "Saved model version and evaluation provenance",
        [*common, "training_run_id", "evaluation_mode", "training_source_run_id"],
    )
    ready = gauge("ready", "Saved replay model results are available", ["replay_run_id"])
    conclusive = gauge("evaluation_conclusive", "Stored report has enough held-out test events")
    windows = gauge("scored_windows", "Saved count of scored replay windows")
    high = gauge("high_windows", "Saved count above each model's threshold", [*common, "model"])
    threshold = gauge("threshold", "Saved threshold; IF is a raw anomaly score", [*common, "model"])
    training = gauge(
        "training_metric",
        "Metric copied from the training report, with its evaluation scope",
        [*common, "model", "metric", "scope"],
    )
    importance = gauge(
        "feature_importance", "Stored mean absolute SHAP value", [*common, "feature"]
    )
    splits = gauge(
        "split_windows", "Stored split size; diagnostic splits can overlap", [*common, "split"]
    )
    match = gauge("match_window_minutes", "Stored event matching window", [*common, "side"])
    warnings = gauge("warning_count", "Number of warnings in the saved report")
    gauge("catalog_truncated", "Catalog exceeds the configured snapshot limit", []).set(
        len(documents) > max_runs
    )
    for document in documents[:max_runs]:
        run = document.get("replay_run_id") or document.get("_id")
        if not run:
            continue
        run = str(run)
        is_ready = document.get("status") == "ready"
        ready.labels(run).set(is_ready)
        version = document.get("model_version")
        if not is_ready or not version:
            continue
        labels = run, str(version)
        info.labels(
            *labels,
            str(document.get("training_run_id") or "unknown"),
            str(document.get("evaluation_mode") or "unknown"),
            str(document.get("training_source_run_id") or "unknown"),
        ).set(1)
        if isinstance(document.get("conclusive"), bool):
            conclusive.labels(*labels).set(document["conclusive"])
        if _number(document.get("scored_windows")):
            windows.labels(*labels).set(document["scored_windows"])
        if isinstance(document.get("warnings"), list):
            warnings.labels(*labels).set(len(document["warnings"]))
        for model, count_key in (
            ("xgboost", "xgboost_alerts"),
            ("isolation_forest", "isolation_forest_high_windows"),
        ):
            value = document.get(count_key)
            if _number(value):
                high.labels(*labels, model).set(value)
            value = document.get(f"{model}_threshold")
            if _number(value):
                threshold.labels(*labels, model).set(value)
        for model, result in sorted(document.get("training_metrics", {}).items()):
            scope = result.get("evaluation_scope") or document.get("evaluation_mode") or "unknown"
            for metric in TRAINING_METRICS:
                value = result.get(metric)
                if _number(value):
                    training.labels(*labels, model, metric, scope).set(value)
        values = document.get("feature_importance", {})
        ranked = sorted(
            ((key, value) for key, value in values.items() if _number(value)),
            key=lambda item: (-item[1], item[0]),
        )
        for feature, value in ranked[:max_features]:
            importance.labels(*labels, feature).set(value)
        for split, detail in sorted(document.get("splits", {}).items()):
            if _number(detail.get("rows")):
                splits.labels(*labels, split).set(detail["rows"])
        for side in ("before", "after"):
            value = document.get("evaluation_params", {}).get(f"{side}_minutes")
            if _number(value):
                match.labels(*labels, side).set(value)
    return generate_latest(registry)


def retraining_metrics(rows: list[dict], limit: int) -> bytes:
    registry = CollectorRegistry()
    info = Gauge(
        "cg_retraining_run_info",
        "Persisted retraining phase and outcome",
        ["run_key", "status", "phase", "candidate_version", "reason"],
        registry=registry,
    )
    duration = Gauge(
        "cg_retraining_duration_seconds",
        "Duration of a completed attempt",
        ["run_key", "status"],
        registry=registry,
    )
    finished = Gauge(
        "cg_retraining_finished_timestamp_seconds",
        "Completion time of an attempt",
        ["run_key", "status"],
        registry=registry,
    )
    decision = Gauge(
        "cg_retraining_decision_passed",
        "Candidate passed evaluation gates; not a release approval",
        ["run_key"],
        registry=registry,
    )
    Gauge(
        "cg_retraining_catalog_truncated",
        "Retraining catalog exceeds the snapshot limit",
        registry=registry,
    ).set(len(rows) > limit)
    for row in rows[:limit]:
        key, status = str(row["_id"]), str(row["status"])
        reason = row.get("error_type") if status == "FAILED" else (row.get("reasons") or [""])[0]
        if row.get("phase") == "comparison" and status == "SKIPPED":
            reason = "champion_cohort_not_comparable"
        info.labels(
            key,
            status,
            str(row.get("phase", "unknown")),
            str(row.get("candidate_version") or ""),
            str(reason or ""),
        ).set(1)
        start, end = row.get("started_at_ts_us"), row.get("finished_at_ts_us")
        if end is not None:
            finished.labels(key, status).set(end / 1_000_000)
            if start is not None and end >= start:
                duration.labels(key, status).set((end - start) / 1_000_000)
        if isinstance(row.get("decision"), dict):
            decision.labels(key).set(bool(row["decision"]["passed"]))
    return generate_latest(registry)


def collect_metrics(repo, options: dict) -> bytes:
    """Keep service and healthy snapshot series visible when one Mongo query fails."""
    model_limit = int(options["model_metrics_max_runs"])
    retraining_limit = int(options["retraining_metrics_max_runs"])
    exporters = (
        lambda: snapshot_metrics(repo),
        lambda: model_snapshot_metrics(
            repo.model_runs(model_limit + 1),
            max_runs=model_limit,
            max_features=int(options["model_metrics_max_features"]),
        ),
        lambda: retraining_metrics(repo.retraining_runs(retraining_limit + 1), retraining_limit),
    )
    output = [generate_latest()]
    for export in exporters:
        try:
            output.append(export())
        except PyMongoError:
            continue
    return b"".join(output)
