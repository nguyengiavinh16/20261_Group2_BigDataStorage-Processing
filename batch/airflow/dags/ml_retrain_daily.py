"""Daily Spark MLlib retraining (MLS-08 loop, scaffold by R1; logic owner R5, Spark/Gold owner R4).

gold.symbol_features_1m (last mllib.window_days, live + history) + gold.pump_cases (+ synthetic runs from
`python -m replay.inject`) → cg_ml.jobs.train_mllib (SparkApplication, image cg-mltrain:dev) → MLflow
model mllib.model_name, alias `challenger`; alias `champion` only when cg_ml.mllib.spec.decide() passes.

- Runs after the nightly Gold refresh (binance_vision_daily at 00:00); no catchup.
- Params: as_of (default: the run's logical date), synthetic dirs (s3a://cg-lake/tmp/ml/synthetic/<run>/),
  dry_run (default True: register the challenger, never promote, until R5 signs off the gate).
- This file only wires; the manifest comes from cg_batch.spark_k8s like every other batch DAG.
"""

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param

IMAGE = "cg-mltrain:dev"
MAIN = "local:///app/ml/src/cg_ml/jobs/train_mllib.py"
MLFLOW_URI = "http://cg-mlflow.cg-batch:5000"


@dag(
    dag_id="ml_retrain_daily",
    schedule="30 3 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=15)},
    tags=["cryptoguard", "ml", "R5"],
    params={
        "as_of": Param(None, type=["null", "string"], description="YYYY-MM-DD, default: run date"),
        "synthetic": Param(
            None,  # an empty form field is sent as null
            type=["null", "array"],
            items={"type": "string", "pattern": r"^s3a://\S+$"},
            description="replay.inject output dirs, one s3a://... per line; leave empty for none",
        ),
        "dry_run": Param(True, type="boolean", description="never move the champion alias"),
    },
)
def ml_retrain_daily():
    @task
    def train(ds: str | None = None, params: dict | None = None, run_id: str | None = None) -> None:
        import os

        from cg_batch import spark_k8s
        from cryptoguard_common.config import load_config

        p = params or {}
        args = ["--as-of", p.get("as_of") or ds]
        args += [a for d in p.get("synthetic") or [] for a in ("--synthetic", d)]
        args += ["--dry-run"] if p.get("dry_run", True) else []
        job = "train_mllib"
        manifest = spark_k8s.spark_application(
            name=spark_k8s.app_name(job, run_id or ""),
            job=job,
            args=args,
            env=spark_k8s.job_env(os.environ) | {"MLFLOW_TRACKING_URI": MLFLOW_URI},
            image=IMAGE,
            **spark_k8s.resources(load_config()),
        )
        manifest["spec"]["mainApplicationFile"] = MAIN  # the job lives in ml/src, not batch/src
        spark_k8s.submit_and_wait(manifest, timeout_s=2 * 3600)

    train()


ml_retrain_daily()
