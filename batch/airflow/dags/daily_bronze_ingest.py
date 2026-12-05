"""Airflow DAG: daily Bronze ingestion from Binance Vision, AWS ETH, OFAC, Darklist, Pump dataset."""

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

        def __rshift__(self, other):
            return other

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


DEFAULT_ARGS = {
    "owner": "cryptoguard-batch",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="cryptoguard_daily_bronze_ingest",
    default_args=DEFAULT_ARGS,
    description="Daily Bronze ingest: Binance Vision, AWS ETH, OFAC, Darklist, Pump dataset",
    schedule="0 1 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["cryptoguard", "bronze", "ingest"],
) as dag:
    t_trades = BashOperator(
        task_id="ingest_binance_trades",
        bash_command="python -m cg_batch.ingest.binance_vision --date {{ ds }} --dataset trades",
    )
    t_klines = BashOperator(
        task_id="ingest_binance_klines",
        bash_command="python -m cg_batch.ingest.binance_vision --date {{ ds }} --dataset klines_1m",
    )
    t_eth = BashOperator(
        task_id="ingest_aws_eth",
        bash_command="python -m cg_batch.ingest.aws_eth --date {{ ds }} --max-files 1",
    )
    t_ofac = BashOperator(
        task_id="ingest_ofac",
        bash_command="python -m cg_batch.ingest.ofac --date {{ ds }}",
    )
    t_darklist = BashOperator(
        task_id="ingest_darklist",
        bash_command="python -m cg_batch.ingest.darklist --date {{ ds }}",
    )
    t_pump = BashOperator(
        task_id="ingest_pump_dataset",
        bash_command="python -m cg_batch.ingest.pump_dataset",
    )
