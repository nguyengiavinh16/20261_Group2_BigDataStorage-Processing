"""Daily: Bronze (+ Kafka archive, DLQ) → gold.data_quality_daily, output O7 (BAT-14).

Logic lives in cg_batch.quality / cg_batch.jobs.data_quality (unit-tested); this file only submits the job.
- Runs for the previous day (ds) once its files are archived; {"dates": [...]} recomputes chosen days
  (e.g. the pump-case days loaded by binance_vision_daily). Re-runs replace the (dt, source) rows.
"""

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param


@dag(
    dag_id="data_quality_daily",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["cryptoguard", "quality", "R4"],
    params={
        "dates": Param(None, type=["null", "array"], description="YYYY-MM-DD, default: run date")
    },
)
def data_quality_daily():
    @task
    def data_quality(ds: str | None = None, params: dict | None = None, run_id: str | None = None):
        import os

        from cg_batch import spark_k8s
        from cryptoguard_common.config import load_config

        days = sorted(set((params or {}).get("dates") or [ds]))
        job = "data_quality"
        manifest = spark_k8s.spark_application(
            name=spark_k8s.app_name(job, run_id or ""),
            job=job,
            args=[a for d in days for a in ("--date", d)],
            env=spark_k8s.job_env(os.environ),
            **spark_k8s.resources(load_config()),
        )
        spark_k8s.submit_and_wait(manifest)

    data_quality()


data_quality_daily()
