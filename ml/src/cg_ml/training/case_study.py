"""MLS-08: bounded, chronological IsolationForest case study; never a release candidate."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pandas as pd
import yaml

from cg_ml.evaluation.events import select_events
from cg_ml.evaluation.report import wilson_ci
from cg_ml.provenance import git_info
from cg_ml.retraining.snapshot import feature_records, timestamp
from cg_ml.training import dataset as ds
from cg_ml.training import models as m
from cryptoguard_common.timeutil import now_us, us_to_iso


def options(cfg: dict) -> dict:
    path = Path(__file__).resolve().parents[3] / "config/isolation_forest.local.yaml"
    result = {**yaml.safe_load(path.read_text()), **cfg.get("isolation_forest", {})}
    if not 0 < result["threshold_quantile"] < 1:
        raise ValueError("threshold_quantile must be in (0,1)")
    if not 0 < result["min_usd_fraction"] <= 1:
        raise ValueError("min_usd_fraction must be in (0,1]")
    for key in ("n_estimators", "threads"):
        if type(result[key]) is not int or result[key] < 1:
            raise ValueError(f"{key} must be a positive integer")
    return result


def add_model_arguments(parser) -> None:
    parser.add_argument("--model", choices=["both", "isolation-forest"], default="both")
    parser.add_argument("--symbol", help="required for an explicit IsolationForest case study")
    parser.add_argument("--event-id", help="ground-truth event held out for the case study")


def validate_arguments(parser, args) -> None:
    if args.model == "isolation-forest":
        if not args.symbol or not args.event_id:
            parser.error("--model isolation-forest requires --symbol and --event-id")
        if getattr(args, "register", None) == "always":
            parser.error("an IsolationForest case study cannot be registered as cg-pump-model")
    elif args.symbol or args.event_id:
        parser.error("--symbol/--event-id require --model isolation-forest")


def split(
    features: pd.DataFrame,
    event_rows: list[dict],
    *,
    symbol: str,
    event_id: str,
    exchange: str,
    budget: dict,
    min_usd_fraction: float,
) -> tuple[dict[str, ds.Split], dict]:
    """Select one symbol and a calendar interval ending on the held-out UTC event day.

    Train only on earlier complete windows, excluding match windows of all listed same-market
    events, even ones later rejected by inclusion rules. Remaining training windows are unlabelled.
    """
    days = budget["max_days_history"]
    if days < 2 or budget["max_symbols"] < 1:
        raise ValueError("case study needs budget for one symbol and at least two days")
    targets = [r for r in event_rows if r["event_id"] == event_id]
    if len(targets) != 1:
        raise ValueError("--event-id must identify exactly one ground-truth row")
    target = targets[0]
    if target["symbol"] != symbol or target["exchange"] != exchange:
        raise ValueError("selected event does not match --symbol/--exchange")
    start = timestamp(int(target["start_ts_us"]))
    test_start = start // ds.DAY_US * ds.DAY_US
    test_end = test_start + ds.DAY_US
    if start - ds.MATCH_BEFORE_US < test_start or start + ds.MATCH_AFTER_US + 60_000_000 > test_end:
        raise ValueError("event matching window crosses the held-out UTC day boundary")
    lower = test_end - days * ds.DAY_US
    frame = pd.DataFrame(feature_records(features))
    if frame.empty:
        raise ValueError("no valid 60 s Gold windows")
    rows = ds.prepare(
        frame[
            (frame.symbol == symbol)
            & (frame.exchange == exchange)
            & frame.window_start_ts_us.between(lower, test_end, inclusive="left")
        ],
        exchange,
    )
    if symbol not in ds.usd_symbols(rows, min_fraction=min_usd_fraction):
        raise ValueError("selected cohort lacks sufficient Gold USD-volume coverage")
    market_events = [r for r in event_rows if r["symbol"] == symbol and r["exchange"] == exchange]
    event_set = select_events(market_events, usd_symbols=frozenset({symbol}))
    if not any(e.event_id == event_id for e in event_set.events):
        raise ValueError("selected event was rejected by the training inclusion rules")
    train_rows = rows[rows.window_end_ts_us <= test_start]
    before_purge = len(train_rows)
    for event in market_events:
        event_start = timestamp(int(event["start_ts_us"]))
        train_rows = train_rows[
            ~train_rows.window_start_ts_us.between(
                event_start - ds.MATCH_BEFORE_US, event_start + ds.MATCH_AFTER_US
            )
        ]
    test_rows = rows[(rows.window_start_ts_us >= test_start) & (rows.window_end_ts_us <= test_end)]
    test_events = ds.usable_events(
        test_rows,
        [e for e in event_set.events if test_start <= e.start_ts_us < test_end],
    )
    if not any(e.event_id == event_id for e in test_events):
        raise ValueError("selected event has no positive feature window on the test day")
    for name, part in (("train", train_rows), ("test", test_rows)):
        if part.empty:
            raise ValueError(f"case study has no {name} windows")
        if part.volume_z.isna().all() or part.baseline_volume_usd.isna().all():
            raise ValueError(f"case study {name} baseline is entirely missing")
    return {
        "train": ds.Split("train", train_rows, []),
        "test": ds.Split("test", test_rows, test_events),
    }, {
        "event_id": event_id,
        "symbol": symbol,
        "exchange": exchange,
        "from_ts_us": lower,
        "test_day": us_to_iso(test_start)[:10],
        "test_day_start_ts_us": test_start,
        "test_day_end_ts_us": test_end,
        "input_rows": len(features),
        "selected_rows_before_purge": len(rows),
        "training_event_windows_removed": before_purge - len(train_rows),
        "source_event_count": len(event_rows),
        "events_rejected": [[r.event_id, r.reason] for r in event_set.rejected],
        "data_budget": dict(budget),
    }


def run(features, event_rows, *, symbol, event_id, exchange, budget, settings, rule):
    """Pure fit/evaluation: no downloads, registry operations, I/O or test-driven tuning."""
    splits, selection = split(
        features,
        event_rows,
        symbol=symbol,
        event_id=event_id,
        exchange=exchange,
        budget=budget,
        min_usd_fraction=settings["min_usd_fraction"],
    )
    train, test = splits["train"], splits["test"]
    forest = m.fit_isolation_forest(
        train.rows,
        n_jobs=settings["threads"],
        n_estimators=settings["n_estimators"],
        random_state=settings["random_state"],
    )
    threshold, reliable = m.iforest_threshold(
        m.score_isolation_forest(forest, train.rows), settings["threshold_quantile"]
    )
    test_scores = m.score_isolation_forest(forest, test.rows)
    warnings = [
        "Exploratory case study, not a conclusive evaluation or a release candidate.",
        "Label/control coverage and temporal lineage of R4 baselines are not independently verified.",
        "Training windows are unlabelled; excluding known events does not certify normal trading.",
        "Metrics describe observed windows only; sparse symbol-days are not complete 24-hour coverage.",
    ]
    if not reliable:
        warnings.append("Too few training rows to calibrate the configured tail quantile reliably.")
    labelled = test.rows[~ds.ambiguous_rows(test.rows, test.events)]
    both_classes = ds.label_rows(labelled, test.events).nunique() == 2
    if not both_classes:
        warnings.append("Test windows do not contain both classes; PR-AUC is unavailable.")
    report = {
        "evaluation_mode": "isolation_forest_case_study",
        "conclusive": False,
        "registered": False,
        "auto_promote": False,
        "replay_run_id": None,
        "exchange": exchange,
        "feature_columns": list(ds.FEATURE_COLUMNS),
        "selection": selection,
        "model_params": settings,
        "threshold_selected_on": "training_scores_only",
        "threshold_reliable": reliable,
        "evaluation_params": {
            "before_minutes": ds.MATCH_BEFORE_US // 60_000_000,
            "after_minutes": ds.MATCH_AFTER_US // 60_000_000,
        },
        "splits": {
            name: {
                "rows": len(part.rows),
                "events": [e.event_id for e in part.events],
                "start_ts_us": int(part.rows.window_start_ts_us.min()),
                "end_ts_us": int(part.rows.window_end_ts_us.max()),
                "observed_windows_by_day": {
                    us_to_iso(int(day) * ds.DAY_US)[:10]: int(count)
                    for day, count in (part.rows.window_start_ts_us // ds.DAY_US)
                    .value_counts()
                    .sort_index()
                    .items()
                },
                "baseline_missing_fraction": float(part.rows.volume_z.isna().mean()),
            }
            for name, part in splits.items()
        },
        "test_events": [vars(e) for e in test.events],
        "results": {
            "isolation_forest": {
                **m.event_metrics(m.to_alerts(test.rows, test_scores, threshold), test),
                "threshold": threshold,
                "pr_auc": m.pr_auc(test, test_scores) if both_classes else None,
                "evaluation_scope": "held_out_event_day_observed_windows",
            },
            rule["version"]: {
                **m.event_metrics(m.rule_alerts(test.rows, rule), test),
                "evaluation_scope": "held_out_event_day_observed_windows",
            },
        },
        "explanation": "Raw anomaly score; XGBoost SHAP and probability scoring do not apply.",
        "warnings": warnings,
    }
    for result in report["results"].values():
        result["recall_ci95"] = list(wilson_ci(result["detected_events"], result["n_events"]))
    scores = test.rows[["symbol", "exchange", "window_start_ts_us", "window_end_ts_us"]].copy()
    scores["isolation_forest_score"] = test_scores
    scores["threshold"] = threshold
    scores["is_high"] = test_scores >= threshold
    return report, forest, scores


def markdown(report: dict) -> str:
    selected = report["selection"]
    lines = [
        "# IsolationForest — case study ngoại tuyến (MLS-08)",
        "",
        "**Không đủ để kết luận; không phải kết quả replay hay ứng viên phát hành.**",
        f"Symbol/sàn: `{selected['symbol']}` / `{selected['exchange']}`. "
        f"Ngày test UTC: {selected['test_day']}; sự kiện chọn trước: `{selected['event_id']}`.",
        "",
        f"Train: {report['splits']['train']['rows']} cửa sổ trước ngày test; "
        f"test: {report['splits']['test']['rows']} cửa sổ thực tế. "
        "Ngưỡng lấy từ train, không chỉnh theo test.",
        "",
        "| Model/rule | Vụ phát hiện/tổng | Precision | P@10 | Độ trễ có dấu (s) | Alert sai/ngày quan sát |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for name, result in report["results"].items():
        lines.append(
            f"| {name} | {result['detected_events']}/{result['n_events']} | "
            f"{result['precision']:.3f} | {result['precision_at_10']:.3f} | "
            f"{result['median_lead_s']} | {result['false_alerts_per_day']:.3f} |"
        )
    lines += ["", "## Phạm vi và giới hạn", ""]
    lines.extend(f"- {warning}" for warning in report["warnings"])
    lines += [
        "",
        "Số cửa sổ từng ngày, Wilson CI 95%, hash nguồn và tham số nằm trong report JSON.",
        "",
    ]
    return "\n".join(lines)


def save(report: dict, forest, scores: pd.DataFrame, out: Path, sources: dict[str, Path]) -> dict:
    """Persist local case-study artifacts. Source hashes identify the exact inputs."""
    import joblib

    out.parent.mkdir(parents=True, exist_ok=True)
    model_path = out.with_suffix(".model.joblib")
    scores_path = out.with_suffix(".scores.csv")
    provenance = {}
    for key, path in sources.items():
        with path.open("rb") as handle:
            provenance[key] = {
                "path": str(path.resolve()),
                "sha256": hashlib.file_digest(handle, "sha256").hexdigest(),
            }
    report.update(
        git=git_info(),
        generated_at_ts_us=now_us(),
        sources=provenance,
        artifacts={
            "model": str(model_path),
            "scores": str(scores_path),
            "markdown": str(out.with_suffix(".md")),
        },
    )
    joblib.dump(forest, model_path)
    scores.to_csv(scores_path, index=False)
    out.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf-8")
    out.with_suffix(".md").write_text(markdown(report), encoding="utf-8")
    return report


def log_to_mlflow(report: dict, forest, cfg: dict, report_path: Path) -> None:
    """Log only an experiment artifact, never register or change a model alias."""
    import mlflow
    import mlflow.sklearn

    mlflow.set_tracking_uri(cfg["mlflow"]["tracking_uri"])
    mlflow.set_experiment(cfg["mlflow"]["experiment"])
    with mlflow.start_run(run_name="isolation-forest-case-study"):
        mlflow.set_tags(
            {
                "evaluation_mode": report["evaluation_mode"],
                "conclusive": "false",
                "registered": "false",
                "git_commit": report["git"]["commit"],
            }
        )
        mlflow.log_params(
            {
                **report["model_params"],
                "symbol": report["selection"]["symbol"],
                "event_id": report["selection"]["event_id"],
                "features": ",".join(report["feature_columns"]),
            }
        )
        for name, result in report["results"].items():
            mlflow.log_metrics(
                {
                    f"{name}/{key}": value
                    for key, value in result.items()
                    if isinstance(value, int | float)
                }
            )
        mlflow.log_artifact(str(report_path))
        mlflow.log_artifact(report["artifacts"]["scores"])
        mlflow.log_artifact(report["artifacts"]["markdown"])
        mlflow.sklearn.log_model(forest, "isolation_forest", serialization_format="cloudpickle")
