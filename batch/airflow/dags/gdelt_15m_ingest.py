"""Every 15 minutes: ingest GDELT 2.0 GKG feed to Bronze for NO_NEWS reason enrichment (BAT-12)."""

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


from cg_batch.ingest.gdelt import ingest_gdelt_latest


@dag(
    dag_id="gdelt_15m_ingest",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["cryptoguard", "bronze", "gdelt", "R4"],
)
def gdelt_15m_ingest():
    @task
    def fetch_gdelt(ds: str | None = None) -> dict:
        return ingest_gdelt_latest(date_override=ds)

    fetch_gdelt()


if _HAS_AIRFLOW:
    gdelt_15m_ingest()
