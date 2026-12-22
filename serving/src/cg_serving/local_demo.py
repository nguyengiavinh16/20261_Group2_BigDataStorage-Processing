"""Serve the attached Gold export in an explicitly labelled, in-memory replay demo.

PYTHONPATH=libs/common/src:ml/src:serving/src:streaming/detector/src \
    python -m cg_serving.local_demo --data-dir data

This is an offline R5 demonstration, not a replacement for Kafka/Mongo/kind verification.
"""

import argparse
import logging
from pathlib import Path


def create_app(
    data_dir: Path, run_id: str = "r5-attached-gold-v1", *, with_model: bool = True, bundle=None
):
    import mongomock
    import pandas as pd
    from fastapi import HTTPException

    from cg_ml.evaluation.attached import assess, configuration, populate
    from cg_serving.api import app, get_repo
    from cg_serving.model_replay import (
        group_alerts,
        load_bundle,
        score_replay,
        select_records,
        store_model_results,
    )
    from cg_serving.repo import Repo
    from cg_serving.settings import settings
    from cryptoguard_common.config import load_config

    gold = data_dir / "gold"
    cfg = load_config()
    report, docs, alerts = assess(
        pd.read_parquet(gold / "symbol_features_1m.parquet"),
        gold / "pump_cases.parquet",
        cfg,
        configuration(),
        run_id,
    )
    model_scores = []
    model_status = {"status": "disabled" if not with_model else "unavailable"}
    if with_model:
        try:
            options = settings()
            bundle = bundle or load_bundle(
                options["local_model_tracking_uri"],
                options["local_model_name"],
                options["local_model_version"],
            )
            model_scores, model_alerts, model_status = score_replay(docs, bundle)
            # The final demo uses the trained event day and assets for both rule and ML views.
            docs = select_records(docs, bundle.report)
            keys = {(r["symbol"], r["exchange"], r["window_start_ts_us"]) for r in docs}
            alerts = [
                a for a in alerts if (a["symbol"], a["exchange"], a["window_start_ts_us"]) in keys
            ]
            alerts = group_alerts([*alerts, *model_alerts], cfg["detector"]["case_merge_minutes"])
            report["model"] = model_status
        except Exception as exc:
            logging.getLogger("cg.local_demo").warning(
                "saved model unavailable (%s)", type(exc).__name__
            )
            model_status = {
                "status": "unavailable",
                "message": "Could not load the saved MLS-08 model. Check the model and the MLflow configuration, then restart the dashboard.",
            }
    db = mongomock.MongoClient()["cryptoguard_offline"]
    counts = populate(db, gold, run_id, docs, alerts)
    store_model_results(db, run_id, model_scores, model_status)

    def local_repo(mode: str = "live", replay_run_id: str | None = None):
        try:
            return Repo(db, mode=mode, run_id=replay_run_id)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    app.dependency_overrides[get_repo] = local_repo
    app.state.offline_report = report
    app.state.offline_db = db
    app.state.offline_counts = counts
    app.state.offline_model = model_status
    return app


def main():
    import uvicorn

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--no-model", action="store_true", help="run the rule-only replay")
    args = parser.parse_args()
    app = create_app(args.data_dir, with_model=not args.no_model)
    print(
        f"OFFLINE Gold demo: http://localhost:{args.port}/ui/index.html?mode=replay&replay_run_id=r5-attached-gold-v1#/model",
        flush=True,
    )
    uvicorn.run(app, host="127.0.0.1", port=args.port)


if __name__ == "__main__":
    main()
