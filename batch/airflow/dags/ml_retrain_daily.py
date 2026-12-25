"""Daily Spark MLlib retraining (MLS-08 loop, scaffold by R1; logic owner R5, Spark/Gold owner R4).

gold.symbol_features_1m (last mllib.window_days, live + history) + gold.pump_cases (+ synthetic runs from
`python -m replay.inject`) → cg_ml.jobs.train_mllib (SparkApplication, image cg-mltrain:dev) → MLflow
model mllib.model_name, alias `challenger`; alias `champion` only when cg_ml.mllib.spec.decide() passes.
Second task `compare_models` (R4): cg_batch.jobs.compare_pump_models trains several models on the labelled
historical pumps in MinIO, compares them and registers the best one as cg-pump-model-gold.

- The tasks are independent, so a failure of one stays visible; they run one after the other to save memory.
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
# Ends in "/": compare_models takes the newest <YYYY-MM-DD>/ snapshot below it (a new folder = new labels).
PUMP_HISTORY = "s3a://cg-lake/tmp/ml/pump-history/"
# mlflow.spark copies the saved model through the DEFAULT file system; with file:/// it fails with "Wrong FS: s3a://".
SPARK_CONF = {"spark.hadoop.fs.defaultFS": "s3a://cg-lake"}


@dag(
    dag_id="ml_retrain_daily",
    schedule="30 3 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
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
        "pump_history": Param(
            PUMP_HISTORY,
            type=["null", "string"],
            description="folder with features.parquet and ground_truth.csv (ending in / = newest dated subfolder); "
            "empty = skip compare_models",
        ),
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
        manifest["spec"]["sparkConf"] = SPARK_CONF
        spark_k8s.submit_and_wait(manifest, timeout_s=2 * 3600)

    @task
    def compare_models(
        ds: str | None = None, params: dict | None = None, run_id: str | None = None
    ) -> None:
        import os

        from airflow.exceptions import AirflowSkipException

        from cg_batch import spark_k8s
        from cryptoguard_common.config import load_config

        p = params or {}
        if not p.get("pump_history"):
            raise AirflowSkipException("no pump_history folder given")
        args = ["--data", p["pump_history"], "--as-of", p.get("as_of") or ds]
        args += ["--dry-run"] if p.get("dry_run", True) else []
        job = "compare_pump_models"
        manifest = spark_k8s.spark_application(
            name=spark_k8s.app_name(job, run_id or ""),
            job=job,
            args=args,
            env=spark_k8s.job_env(os.environ) | {"MLFLOW_TRACKING_URI": MLFLOW_URI},
            image=IMAGE,
            **spark_k8s.resources(load_config()),
        )
        manifest["spec"]["sparkConf"] = SPARK_CONF
        # scikit-learn and XGBoost train in the driver's Python, outside the JVM heap; the heap carries the
        # 700k training rows to the Spark GBT.
        manifest["spec"]["driver"] |= {
            "cores": 4,
            "coreRequest": "2",
            "memory": "3g",
            "memoryOverhead": "4g",
        }
        spark_k8s.submit_and_wait(manifest, timeout_s=2 * 3600)

    train()
    compare_models()


ml_retrain_daily()
