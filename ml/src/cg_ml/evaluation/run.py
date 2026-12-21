"""Evaluate one replay run and write report O6 (MLS-06). Run from the command line.

Offline (no Mongo) from an exported JSONL of replay alerts:
    PYTHONPATH=ml/src python -m cg_ml.evaluation.run --events ml/evaluation/pump_events_candidates.csv \\
        --alerts-file data/tmp/replay_alerts.jsonl --days-covered 14 --out-dir data/notebook-outputs/reports

From Mongo (alerts_replay written by the sink in replay mode):
    PYTHONPATH=ml/src python -m cg_ml.evaluation.run --events ... --mongo --run-id <id> --days-covered 14

MLflow logging is ON by default (team/05 MLS-06: results saved to MLflow). If mlflow is missing or
the tracking server is unreachable, the local report files are still written and a warning is logged.
Use --no-mlflow to skip it.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
from pathlib import Path

from cg_ml.evaluation.btc_replay import covered_events, verify_windows
from cg_ml.evaluation.events import load_events, read_event_rows
from cg_ml.evaluation.report import build_report, render_markdown
from cryptoguard_common.config import load_config
from cryptoguard_common.replay_fx import BTC_POLICY, rate_symbol

log = logging.getLogger("cg.eval")


def load_alerts_jsonl(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def load_mongo(run_id: str, collection: str) -> list[dict]:
    from pymongo import MongoClient

    cfg = load_config()
    with MongoClient(cfg["mongo"]["uri"]) as client:
        db = client[cfg["mongo"]["db"]]
        return list(
            db[collection].find(
                {"replay_run_id": run_id}, {"_id": 0, "computed_at": 0, "_stored_at_ts_us": 0}
            )
        )


def _mlflow_name(label: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.\-/]", "_", label)


def log_to_mlflow(report: dict, md_path: Path, json_path: Path) -> None:
    try:
        import mlflow
    except ImportError:
        log.warning("mlflow not installed; report written locally only")
        return
    cfg = load_config()
    mlflow.set_tracking_uri(cfg["mlflow"]["tracking_uri"])
    mlflow.set_experiment(cfg["mlflow"]["experiment"])
    with mlflow.start_run(run_name=f"eval-{report['run_id']}"):
        mlflow.log_params(
            {
                "replay_run_id": report["run_id"],
                "n_events": len(report["events_used"]),
                **{f"param_{k}": str(v) for k, v in report["params"].items()},
            }
        )
        for label, v in report["versions"].items():
            prefix = _mlflow_name(label)
            metrics = {
                f"{prefix}/recall": v["recall"],
                f"{prefix}/precision": v["precision"],
                f"{prefix}/precision_at_10": v["precision_at_10"],
                f"{prefix}/false_alerts_per_day": v["false_alerts_per_day"],
            }
            if v["median_delay_s"] is not None:
                metrics[f"{prefix}/median_delay_s"] = v["median_delay_s"]
            mlflow.log_metrics({k: float(x) for k, x in metrics.items() if x is not None})
        mlflow.log_artifact(str(md_path))
        mlflow.log_artifact(str(json_path))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Evaluate a replay run (MLS-06)")
    parser.add_argument("--events", required=True, type=Path)
    parser.add_argument(
        "--btc-manifest", type=Path, help="Proposed BTC cohort only, R2 --btc-usd manifest"
    )
    parser.add_argument(
        "--features-file", type=Path, help="Replay features JSONL for --btc-manifest"
    )
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--alerts-file", type=Path)
    src.add_argument("--mongo", action="store_true")
    parser.add_argument("--run-id", help="required with --mongo; filters --alerts-file too")
    parser.add_argument("--days-covered", type=float, required=True)
    parser.add_argument("--before-minutes", type=int, default=10)
    parser.add_argument("--after-minutes", type=int, default=30)
    parser.add_argument("--out-dir", type=Path, default=Path("data/notebook-outputs/reports"))
    parser.add_argument("--no-mlflow", action="store_true", help="do not log to MLflow")
    parser.add_argument(
        "--version", action="append", help="expected version, including zero-alert versions"
    )
    args = parser.parse_args(argv)
    if args.mongo and not args.run_id:
        parser.error("--mongo needs --run-id")
    if args.features_file and (not args.btc_manifest or args.mongo):
        parser.error("--features-file requires --btc-manifest and --alerts-file")
    if args.btc_manifest:
        if not (args.run_id or "").strip() or not args.version:
            parser.error("--btc-manifest requires --run-id and --version, even for zero alerts")
        if not args.mongo and not args.features_file:
            parser.error("--btc-manifest needs --features-file or --mongo")

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    if args.mongo:
        alerts = load_mongo(args.run_id, "alerts_replay")
    else:
        alerts = load_alerts_jsonl(args.alerts_file)
        if args.run_id and not args.btc_manifest:
            alerts = [a for a in alerts if a.get("replay_run_id") == args.run_id]

    if args.btc_manifest:
        manifest = json.loads(args.btc_manifest.read_text(encoding="utf-8"))
        features = (
            load_mongo(args.run_id, "symbol_features_replay")
            if args.mongo
            else load_alerts_jsonl(args.features_file)
        )
        covered = verify_windows(
            manifest,
            features,
            alerts,
            run_id=args.run_id,
            native_rate=rate_symbol(load_config()),
            days_covered=args.days_covered,
        )
        event_set, controls = covered_events(
            read_event_rows(args.events),
            covered,
            before_minutes=args.before_minutes,
            after_minutes=args.after_minutes,
        )
    else:
        event_set = load_events(args.events)

    report = build_report(
        alerts,
        event_set,
        days_covered=args.days_covered,
        before_minutes=args.before_minutes,
        after_minutes=args.after_minutes,
        run_id=args.run_id,
        expected_versions=args.version,
    )
    if args.btc_manifest:
        report["params"].update(
            usd_policy=BTC_POLICY,
            rate_symbol=manifest["rate_symbol"],
            replay_dates=manifest["dates"],
            control_days=controls,
            verified_trades=manifest["count"],
        )
        report["warnings"].append(
            f"Thử nghiệm {BTC_POLICY} ({manifest['rate_symbol']}). "
            "Báo cáo tách riêng, chờ duyệt ADR-0010. Không gộp với replay strict USD."
        )
        report["warnings"].append(
            "Ngày đối chứng UTC theo cặp giao dịch — "
            + ", ".join(f"{s} ({', '.join(days)})" for s, days in controls.items())
        )
        args.out_dir = args.out_dir / BTC_POLICY
    run_id = re.sub(r"[^A-Za-z0-9_.-]", "_", report["run_id"] or "empty")
    args.out_dir.mkdir(parents=True, exist_ok=True)
    json_path = args.out_dir / f"{run_id}.json"
    md_path = args.out_dir / f"{run_id}.md"
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    md_path.write_text(render_markdown(report), encoding="utf-8")
    log.info("report written: %s and %s", md_path, json_path)
    if not args.no_mlflow:
        try:
            log_to_mlflow(report, md_path, json_path)
        except Exception as exc:  # tracking server down: keep the local report, warn loudly
            log.warning("MLflow logging failed, local report kept: %s", exc)


if __name__ == "__main__":
    main()
