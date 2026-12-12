"""Daily: refresh OFAC, MEW darklist, and Sapienza pump dataset -> Bronze -> cg.silver.labels (BAT-06)."""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow.decorators import dag, task

    _HAS_AIRFLOW = True
except ImportError:  # pragma: no cover
    _HAS_AIRFLOW = False

    def task(fn):
        return fn

    def dag(**_kwargs):
        def _wrap(fn):
            return fn
        return _wrap


from _spark_app import build_spark_application_spec, submit_spark_application

from cg_batch.ingest.darklist import ingest_darklist
from cg_batch.ingest.ofac import ingest_ofac
from cg_batch.ingest.pump_dataset import ingest_pump_dataset


@dag(
    dag_id="labels_refresh_daily",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["cryptoguard", "bronze", "labels", "R4"],
)
def labels_refresh_daily():
    @task
    def fetch_ofac(ds: str | None = None) -> dict:
        assert ds is not None
        return ingest_ofac(ds)

    @task
    def fetch_darklist(ds: str | None = None) -> dict:
        assert ds is not None
        return ingest_darklist(ds)

    @task
    def fetch_pump_dataset() -> dict:
        return ingest_pump_dataset()

    @task
    def build_silver_labels(_ofac: dict, _dark: dict, _pump: dict, ds: str | None = None) -> dict:
        date_str = ds or datetime.utcnow().strftime("%Y-%m-%d")
        spec = build_spark_application_spec(
            name=f"cg-silver-labels-{date_str}",
            main_module_path="local:///app/batch/src/cg_batch/jobs/silver_labels.py",
            arguments=["--date", date_str],
        )
        return submit_spark_application(spec)

    build_silver_labels(fetch_ofac(), fetch_darklist(), fetch_pump_dataset())


if _HAS_AIRFLOW:
    labels_refresh_daily()
