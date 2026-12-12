"""Daily: ingest AWS Public Blockchain ETH token_transfers -> Bronze -> cg.silver.onchain_transfers (BAT-07)."""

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

from cg_batch.ingest.aws_eth import ingest_aws_eth_day


@dag(
    dag_id="aws_eth_transfers_daily",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["cryptoguard", "bronze", "onchain", "R4"],
)
def aws_eth_transfers_daily():
    @task
    def fetch_aws_eth(ds: str | None = None) -> dict:
        assert ds is not None
        return ingest_aws_eth_day(ds, allow_empty=True)

    @task
    def build_silver_onchain(_ingest_res: dict, ds: str | None = None) -> dict:
        date_str = ds or datetime.utcnow().strftime("%Y-%m-%d")
        spec = build_spark_application_spec(
            name=f"cg-silver-onchain-{date_str}",
            main_module_path="local:///app/batch/src/cg_batch/jobs/silver_onchain_transfers.py",
            arguments=["--date", date_str],
        )
        return submit_spark_application(spec)

    build_silver_onchain(fetch_aws_eth())


if _HAS_AIRFLOW:
    aws_eth_transfers_daily()
