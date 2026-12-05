"""Airflow DAG: 15-minute GDELT 2.0 news ingestion to Bronze & Redis."""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow import DAG  # type: ignore[import-not-found]
    from airflow.operators.bash import BashOperator  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover
    _ACTIVE_DAG: "DAG | None" = None

    class BashOperator:  # type: ignore[no-redef]
        def __init__(self, task_id: str, bash_command: str, dag=None, **kwargs):
            self.task_id = task_id
            self.bash_command = bash_command
            target_dag = dag or _ACTIVE_DAG
            if target_dag is not None:
                target_dag.tasks[task_id] = self

    class DAG:  # type: ignore[no-redef]
        def __init__(self, dag_id: str, **kwargs):
            self.dag_id = dag_id
            self.kwargs = kwargs
            self.tasks: dict[str, BashOperator] = {}

        def __enter__(self):
            global _ACTIVE_DAG
            _ACTIVE_DAG = self
            return self

        def __exit__(self, *args):
            global _ACTIVE_DAG
            _ACTIVE_DAG = None
            return False


with DAG(
    dag_id="cryptoguard_gdelt_15m_ingest",
    default_args={
        "owner": "cryptoguard-batch",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    description="15m GDELT GKG fetch and Redis news:gdelt:<ASSET> update",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["cryptoguard", "gdelt", "news"],
) as dag:
    t_gdelt = BashOperator(
        task_id="ingest_gdelt_news",
        bash_command="python -m cg_batch.ingest.gdelt",
    )
