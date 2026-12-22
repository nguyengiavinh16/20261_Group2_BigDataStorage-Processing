"""MLS-08 retraining worker. New versions await review; this worker never changes champion."""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

from cg_ml.retraining.policy import (
    candidate_gate,
    exclude_rejected_windows,
    purged_time_split,
    readiness,
)
from cg_ml.retraining.settings import configuration
from cg_ml.retraining.snapshot import digest, encoded
from cg_ml.scoring import PumpScorer
from cg_ml.training import models
from cg_ml.training.train import run as train_models
from cryptoguard_common.log import get_logger
from cryptoguard_common.paths import repo_root
from cryptoguard_common.timeutil import now_us

log = get_logger("cg.retraining")
TERMINAL = {
    "SKIPPED",
    "REJECTED",
    "AWAITING_REVIEW",
    "OFFLINE_EVALUATED",
    "PROMOTED",
    "ROLLED_BACK",
}
POLICY_KEYS = (
    "min_rows",
    "min_usd_fraction",
    "min_baseline_fraction",
    "min_complete_fraction",
    "min_event_days",
    "min_test_events",
    "min_recall",
    "min_precision",
    "max_false_alerts_per_day",
    "max_recall_regression",
    "max_precision_regression",
    "max_false_alerts_regression",
    "threads",
    "score_atol",
    "score_rtol",
)


def code_fingerprint():
    root = repo_root()
    paths = list((root / "ml/src").rglob("*.py"))
    paths += [
        root / "libs/common/src/cryptoguard_common/features.py",
        root / "streaming/detector/src/detector/rules.py",
        root / "contracts/schemas/symbol_features_1m.v1.schema.json",
    ]
    return digest(
        b"".join(str(p.relative_to(root)).encode() + p.read_bytes() for p in sorted(paths))
    )


def execute(uri, cfg, runs, storage, registry=None, *, offline=False):
    options = cfg["retraining"]
    key = digest(encoded({"invalid_request": uri}))
    with runs.lock() as lease:
        try:
            manifest, frame, events, _ = storage.load(uri)
            policy = {k: options[k] for k in POLICY_KEYS}
            identity = {
                "cohort_id": manifest["cohort_id"],
                "policy": policy,
                "rule": cfg["detector"]["pump_rule"],
                "code": code_fingerprint(),
                "offline": offline,
            }
            key = digest(encoded(identity))
            previous = runs.get(key) or {}
            if previous.get("status") in TERMINAL:
                result = runs.save(key, {"last_seen_snapshot_id": manifest["snapshot_id"]})
                return {**result, "deduplicated": True}
            runs.save(
                key,
                {
                    "status": "RUNNING",
                    "phase": "readiness",
                    "attempt": previous.get("attempt", 0) + 1,
                    "started_at_ts_us": now_us(),
                    "snapshot_id": manifest["snapshot_id"],
                    "cohort_id": manifest["cohort_id"],
                    "snapshot_uri": uri,
                    "offline": offline,
                    "reasons": [],
                    "finished_at_ts_us": None,
                    "decision": None,
                },
            )
            reasons, event_set, splits = readiness(frame, events, options)
            if reasons:
                return runs.save(
                    key,
                    {
                        "status": "SKIPPED",
                        "phase": "readiness",
                        "reasons": reasons,
                        "finished_at_ts_us": now_us(),
                    },
                )
            lease.check()
            base_version = (
                previous["base_version"]
                if "base_version" in previous
                else (registry.champion() if registry else None)
            )
            runs.save(key, {"base_version": base_version, "phase": "comparison"})
            recovered = registry.completed(key) if registry else None
            if recovered:
                mlflow_run, report = recovered
                decision = report["retraining"]["decision"]
            else:
                champion = None
                if base_version is not None:
                    try:
                        champion = registry.evaluate_champion(base_version, splits["test"])
                    except ValueError as exc:
                        return runs.save(
                            key,
                            {
                                "status": "SKIPPED",
                                "reasons": [str(exc)],
                                "finished_at_ts_us": now_us(),
                            },
                        )
                lease.check()
                runs.save(key, {"phase": "training"})
                training_frame = exclude_rejected_windows(frame, events, event_set)
                report, xgb, forest = train_models(
                    training_frame,
                    event_set,
                    rule=cfg["detector"]["pump_rule"],
                    n_jobs=options["threads"],
                    splitter=purged_time_split,
                )
                test = splits["test"]
                scorer = PumpScorer(
                    xgb.get_booster(),
                    "candidate/pending",
                    report["results"]["xgboost"]["threshold"],
                )
                online = [
                    score.probability for score in scorer.score_many(test.rows.to_dict("records"))
                ]
                offline_scores = models.score_xgboost(xgb, test.rows)
                parity = all(
                    math.isclose(a, b, abs_tol=options["score_atol"], rel_tol=options["score_rtol"])
                    for a, b in zip(online, offline_scores, strict=True)
                )
                decision = candidate_gate(report, champion, options)
                if not parity:
                    decision["passed"] = False
                    decision["reasons"].append("offline_online_score_mismatch")
                report["retraining"] = {
                    **identity,
                    "run_key": key,
                    "snapshot_id": manifest["snapshot_id"],
                    "manifest": manifest,
                    "base_version": base_version,
                    "decision": decision,
                    "offline_online_parity": parity,
                    "auto_promote": False,
                    "excluded_rejected_event_windows": len(frame) - len(training_frame),
                }
                lease.check()
                runs.save(key, {"phase": "logging"})
                mlflow_run = registry.publish(key, report, xgb, forest) if registry else None
            lease.check()
            version = None
            if not offline and decision["passed"]:
                version = registry.register_candidate(mlflow_run, key)
            status = (
                "OFFLINE_EVALUATED"
                if offline
                else ("AWAITING_REVIEW" if decision["passed"] else "REJECTED")
            )
            return runs.save(
                key,
                {
                    "status": status,
                    "phase": "finished",
                    "mlflow_run_id": mlflow_run,
                    "candidate_version": version,
                    "decision": decision,
                    "report": report,
                    "reasons": decision["reasons"],
                    "finished_at_ts_us": now_us(),
                },
            )
        except Exception as exc:
            failed_phase = (runs.get(key) or {}).get("phase", "snapshot_validation")
            runs.save(
                key,
                {
                    "status": "FAILED",
                    "phase": "failed",
                    "error_type": type(exc).__name__,
                    "failed_phase": failed_phase,
                    "quarantined": failed_phase == "snapshot_validation",
                    "snapshot_uri": uri,
                    "reasons": [str(exc)],
                    "finished_at_ts_us": now_us(),
                },
            )
            raise


def main(argv=None):
    from cg_ml.retraining.registry import ModelRegistry
    from cg_ml.retraining.state import FileRuns, MongoRuns
    from cg_ml.retraining.storage import SnapshotStorage

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--snapshot",
        help="immutable manifest path/URI; defaults to the configured MinIO latest pointer",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="explicit local evaluation; no registry lookup, model persistence or promotion",
    )
    parser.add_argument("--state-dir", type=Path, default=Path("data/retraining/runs"))
    parser.add_argument("--out", type=Path, help="write final outcome JSON separately from logs")
    args = parser.parse_args(argv)
    cfg = configuration()
    storage = SnapshotStorage(cfg)
    uri = args.snapshot or storage.latest()
    if args.offline:
        result = execute(uri, cfg, FileRuns(args.state_dir), storage, offline=True)
    else:
        from pymongo import MongoClient

        with MongoClient(cfg["mongo"]["uri"], serverSelectionTimeoutMS=3000) as client:
            result = execute(
                uri,
                cfg,
                MongoRuns(client[cfg["mongo"]["db"]], cfg["retraining"]),
                storage,
                ModelRegistry(cfg),
            )
    log.info("retraining finished", extra={"status": result["status"], "run_key": result["_id"]})
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(result, indent=2, sort_keys=True, allow_nan=False))
    print(json.dumps(result, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
