"""Daily: Silver Iceberg + Bronze Kafka -> Gold tables, Redis/Mongo exports & O7 Data Quality."""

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


def build_gold_specs(date_str: str, *, profile: str = "local") -> dict[str, dict]:
    """Return SparkApplication specs for all Gold & O7 Data Quality jobs."""
    return {
        "symbol_features": build_spark_application_spec(
            name=f"cg-gold-features-{date_str}",
            main_module_path="local:///app/batch/src/cg_batch/jobs/gold_symbol_features.py",
            arguments=["--date", date_str],
            profile=profile,
        ),
        "pump_cases": build_spark_application_spec(
            name=f"cg-gold-pump-cases-{date_str}",
            main_module_path="local:///app/batch/src/cg_batch/jobs/gold_pump_cases.py",
            arguments=[],
            profile=profile,
        ),
        "wallet_graph": build_spark_application_spec(
            name=f"cg-gold-wallet-graph-{date_str}",
            main_module_path="local:///app/batch/src/cg_batch/jobs/wallet_graph.py",
            arguments=["--date", date_str],
            profile=profile,
        ),
        "alerts_history": build_spark_application_spec(
            name=f"cg-gold-alerts-history-{date_str}",
            main_module_path="local:///app/batch/src/cg_batch/jobs/gold_alerts_history.py",
            arguments=["--date", date_str],
            profile=profile,
        ),
        "data_quality": build_spark_application_spec(
            name=f"cg-gold-data-quality-{date_str}",
            main_module_path="local:///app/batch/src/cg_batch/jobs/data_quality.py",
            arguments=["--date", date_str],
            profile=profile,
        ),
    }


@dag(
    dag_id="gold_daily_pipeline",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["cryptoguard", "gold", "graph", "data-quality", "R4"],
)
def gold_daily_pipeline():
    @task
    def run_gold_features(ds: str | None = None) -> dict:
        date_str = ds or datetime.utcnow().strftime("%Y-%m-%d")
        return submit_spark_application(build_gold_specs(date_str)["symbol_features"])

    @task
    def run_gold_pump_cases(ds: str | None = None) -> dict:
        date_str = ds or datetime.utcnow().strftime("%Y-%m-%d")
        return submit_spark_application(build_gold_specs(date_str)["pump_cases"])

    @task
    def run_wallet_graph(ds: str | None = None) -> dict:
        date_str = ds or datetime.utcnow().strftime("%Y-%m-%d")
        return submit_spark_application(build_gold_specs(date_str)["wallet_graph"])

    @task
    def run_alerts_history(ds: str | None = None) -> dict:
        date_str = ds or datetime.utcnow().strftime("%Y-%m-%d")
        return submit_spark_application(build_gold_specs(date_str)["alerts_history"])

    @task
    def run_data_quality(
        _feat: dict, _pumps: dict, _graph: dict, _alerts: dict, ds: str | None = None
    ) -> dict:
        date_str = ds or datetime.utcnow().strftime("%Y-%m-%d")
        return submit_spark_application(build_gold_specs(date_str)["data_quality"])

    run_data_quality(
        run_gold_features(),
        run_gold_pump_cases(),
        run_wallet_graph(),
        run_alerts_history(),
    )


if _HAS_AIRFLOW:
    gold_daily_pipeline()
