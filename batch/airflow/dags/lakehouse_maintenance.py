"""Daily: compact and clean every Iceberg table (BAT-17). Logic: cg_batch.jobs.maintenance (unit-tested).

Run it outside the hours of the other DAGs: a MERGE that commits while its files are being compacted has to be
retried. Params: {"tables": ["silver.trades"]} limits the run, {"dry_run": true} only counts orphan files.
"""

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param


@dag(
    dag_id="lakehouse_maintenance",
    schedule="0 3 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["cryptoguard", "maintenance", "R4"],
    params={
        "tables": Param(
            None, type=["null", "array"], description="e.g. silver.trades, default: all"
        ),
        "dry_run": Param(False, type="boolean"),
    },
)
def lakehouse_maintenance():
    @task
    def maintain(params: dict | None = None, run_id: str | None = None):
        import os

        from cg_batch import spark_k8s
        from cryptoguard_common.config import load_config

        p = params or {}
        args = [a for t in p.get("tables") or [] for a in ("--table", t)]
        job = "maintenance"
        manifest = spark_k8s.spark_application(
            name=spark_k8s.app_name(job, run_id or ""),
            job=job,
            args=args + (["--dry-run"] if p.get("dry_run") else []),
            env=spark_k8s.job_env(os.environ),
            # 1g was OOM-killed on gold.stream_quality_1m: the stream adds a snapshot a minute, all planned in the driver
            **spark_k8s.resources(load_config()) | {"driver_memory": "2g"},
        )
        spark_k8s.submit_and_wait(manifest)

    maintain()


lakehouse_maintenance()
