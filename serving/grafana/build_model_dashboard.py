"""Build the local R5 model dashboard. URLs come from the shared config, not panel constants."""

import json
from pathlib import Path

from cryptoguard_common.config import load_config


def build_dashboard(cfg: dict) -> dict:
    source = {"type": "prometheus", "uid": "${DS_PROMETHEUS}"}
    selector = 'replay_run_id=~"${run:regex}"'

    def query(metric, extra=""):
        return f"{metric}{{{selector}{',' + extra if extra else ''}}}"

    panels = []

    def panel(title, kind, expr, x, y, w, h, *, unit="short", note="", legend="", mappings=None):
        item = {
            "id": len(panels) + 1,
            "title": title,
            "type": kind,
            "description": note,
            "datasource": source,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "targets": [
                {
                    "refId": "A",
                    "expr": expr,
                    "instant": True,
                    "range": False,
                    "format": "table" if kind == "table" else "time_series",
                    "legendFormat": legend,
                }
            ],
            "fieldConfig": {
                "defaults": {"unit": unit, "noValue": "No data"},
                "overrides": [],
            },
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}},
        }
        if kind == "bargauge":
            item["options"].update(
                orientation="horizontal", displayMode="gradient", showUnfilled=True
            )
        if unit == "percentunit":
            item["fieldConfig"]["defaults"].update(min=0, max=1, decimals=3)
        if mappings:
            item["fieldConfig"]["defaults"]["mappings"] = [{"type": "value", "options": mappings}]
        panels.append(item)
        return item

    panel(
        "Saved model result",
        "stat",
        query("cg_model_ready"),
        0,
        0,
        6,
        4,
        mappings={
            "0": {"text": "Not ready", "color": "orange"},
            "1": {"text": "Ready", "color": "green"},
        },
    )
    panel(
        "Enough test events to conclude",
        "stat",
        query("cg_model_evaluation_conclusive"),
        6,
        0,
        6,
        4,
        note="Mirrors the report's conclusive flag. An in-sample demo does not demonstrate generalization.",
        mappings={
            "0": {"text": "Not enough", "color": "orange"},
            "1": {"text": "Enough per protocol", "color": "green"},
        },
    )
    panel("Scored replay windows", "stat", query("cg_model_scored_windows"), 12, 0, 6, 4)
    panel("Warnings in training report", "stat", query("cg_model_warning_count"), 18, 0, 6, 4)
    info = panel(
        "Version / training run / evaluation scope",
        "table",
        query("cg_model_run_info"),
        0,
        4,
        24,
        5,
        note="Model snapshot of the selected replay; does not imply this is the champion serving live.",
    )
    info["transformations"] = [
        {
            "id": "organize",
            "options": {
                "excludeByName": {
                    "Time": True,
                    "Value": True,
                    "__name__": True,
                    "job": True,
                    "instance": True,
                    "pod": True,
                    "namespace": True,
                    "service": True,
                    "endpoint": True,
                    "container": True,
                },
                "renameByName": {
                    "replay_run_id": "Replay",
                    "model_version": "Model version",
                    "training_run_id": "MLflow run",
                    "evaluation_mode": "Evaluation scope",
                    "training_source_run_id": "Training data run",
                },
            },
        }
    ]
    panel(
        "Rule and model quality",
        "bargauge",
        query("cg_model_training_metric", 'metric=~"recall|precision|precision_at_10|pr_auc"'),
        0,
        9,
        12,
        9,
        unit="percentunit",
        legend="{{model}} · {{metric}} · {{scope}}",
        note="Raw metrics from the training report. PR-AUC is per window; recall/precision are per event. Compare within the same scope; missing data stays empty.",
    )
    panel(
        "Feature importance · mean |SHAP|",
        "bargauge",
        query("cg_model_feature_importance"),
        12,
        9,
        12,
        9,
        legend="{{feature}}",
        note="Contribution magnitude, not direction of effect. Number of features is capped by config.",
    )
    panel(
        "False alerts / symbol-day",
        "bargauge",
        query("cg_model_training_metric", 'metric="false_alerts_per_day"'),
        0,
        18,
        8,
        6,
        legend="{{model}} · {{scope}}",
    )
    panel(
        "Median lead / delay · seconds",
        "table",
        query("cg_model_training_metric", 'metric=~"median_lead_s|median_delay_s"'),
        8,
        18,
        8,
        6,
        unit="s",
        note="median_lead_s is signed: negative means alerted early; legacy median_delay_s is clipped at 0. Do not add or substitute the two metrics.",
    )
    panel(
        "Evaluated events",
        "bargauge",
        query("cg_model_training_metric", 'metric="n_events"'),
        16,
        18,
        8,
        6,
        legend="{{model}} · {{scope}}",
    )
    panel(
        "Saved model thresholds",
        "table",
        query("cg_model_threshold"),
        0,
        24,
        8,
        6,
        note="XGBoost: uncalibrated probability [0,1]. IsolationForest: raw anomaly score, can be negative; not the same unit.",
    )
    panel(
        "Windows per data split",
        "bargauge",
        query("cg_model_split_windows"),
        8,
        24,
        8,
        6,
        legend="{{split}}",
        note="Diagnostic/supervised_fit may overlap; do not sum the splits into a total.",
    )
    panel(
        "Match window · minutes",
        "bargauge",
        query("cg_model_match_window_minutes"),
        16,
        24,
        8,
        6,
        legend="{{side}}",
        note="Parameter saved in the report; not inferred when missing.",
    )
    panel(
        "Catalog exceeds snapshot limit",
        "stat",
        "cg_model_catalog_truncated",
        0,
        30,
        24,
        3,
        note="0: the whole catalog is visible; 1: only the configured number of runs is exported. Raise the limit deliberately.",
        mappings={
            "0": {"text": "All within limit", "color": "green"},
            "1": {"text": "Catalog truncated", "color": "orange"},
        },
    )
    panel(
        "Retraining · status and reason",
        "table",
        "cg_retraining_run_info",
        0,
        33,
        24,
        7,
        note="Saved worker status. AWAITING_REVIEW is not yet the model serving live; SKIPPED keeps the previous model.",
    )
    panel(
        "Retraining · duration per run",
        "bargauge",
        "cg_retraining_duration_seconds",
        0,
        40,
        12,
        6,
        unit="s",
        legend="{{run_key}} · {{status}}",
    )
    panel(
        "Retraining · completion time",
        "table",
        "cg_retraining_finished_timestamp_seconds * 1000",
        12,
        40,
        12,
        6,
        unit="dateTimeAsIso",
        note="Job completion time; separate from market event time.",
    )
    links = []
    uri = cfg["mlflow"]["tracking_uri"]
    if uri.startswith(("http://", "https://")):
        links.append(
            {
                "title": "MLflow · runs and registry",
                "url": uri,
                "targetBlank": True,
                "type": "link",
            }
        )
    return {
        "uid": "cryptoguard-r5-model",
        "title": "CryptoGuard · Models",
        "schemaVersion": 39,
        "version": 1,
        "refresh": "30s",
        "timezone": "utc",
        "tags": ["cryptoguard", "R5", "MLS-08"],
        "description": "Saved MLS-08 snapshots, isolated by replay. Instant values are not a live score timeline. Missing metrics remain absent. Promotion is done through the reviewed MLflow workflow.",
        "time": {"from": "now-1h", "to": "now"},
        "links": links,
        "templating": {
            "list": [
                {
                    "name": "DS_PROMETHEUS",
                    "label": "Prometheus",
                    "type": "datasource",
                    "query": "prometheus",
                    "refresh": 1,
                },
                {
                    "name": "run",
                    "label": "Replay run",
                    "type": "query",
                    "datasource": source,
                    "query": "label_values(cg_model_ready, replay_run_id)",
                    "refresh": 1,
                    "sort": 1,
                    "multi": False,
                    "includeAll": False,
                },
            ]
        },
        "panels": panels,
    }


if __name__ == "__main__":
    destination = Path(__file__).with_name("cryptoguard-models.json")
    destination.write_text(
        json.dumps(build_dashboard(load_config()), indent=2, ensure_ascii=False) + "\n"
    )
    print(destination)
