"""Daily: binance.vision trades → Bronze (BAT-03) → silver.trades (BAT-04) → gold features (BAT-05).

Logic lives in cg_batch.bronze / cg_batch.jobs (unit-tested); this file only wires Airflow tasks.
- idempotent: re-running a date never duplicates (same sha256 in Bronze → skipped; Silver MERGE on event_id),
- incremental: only missing days are downloaded, verified against binance.vision .CHECKSUM,
- late files: a file of the run's own day that is not published yet is retried every hour, up to 8 times
  (cg_batch.bronze.not_published_yet); older missing files are final and reported by summarize,
- bounded: config data_budget (max_symbols, max_days_history) unless allow_over_budget is set,
- non-USD pairs (pump pairs are SYM/BTC) also fetch <QUOTE>USDT 1m klines → silver.minute_price → USD notional,
- heavy work runs in Spark: silver_trades submits the SparkApplication cg_batch.jobs.bronze_to_silver_trades
  and waits for it (needs batch/k8s/airflow-spark-submit.rbac.yaml); gold_features does the same for
  cg_batch.jobs.gold_symbol_features and exports baselines to Redis (tomorrow's, or the pump day's).

Manual runs (Trigger DAG w/ config), e.g. the evaluation shortlist or a backfill:
    {"pump_ids": ["GTO-BTC:binance:1604419200000000"], "allow_over_budget": true}
    {"symbols": ["ETH-USDT"], "dates": ["2026-11-20", "2026-11-21"]}
"""

from datetime import datetime, timedelta

from airflow.datasets import Dataset
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param

from cg_batch.silver import DATASET_URI

SILVER_TRADES = Dataset(DATASET_URI)


@dag(
    dag_id="binance_vision_daily",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["cryptoguard", "bronze", "R4"],
    params={
        "symbols": Param(
            None, type=["null", "array"], description="canonical symbols, default: watchlist"
        ),
        "dates": Param(
            None, type=["null", "array"], description="YYYY-MM-DD, default: the run date"
        ),
        "pump_ids": Param(
            None, type=["null", "array"], description="pump_events_candidates.csv ids"
        ),
        "allow_over_budget": Param(False, type="boolean"),
        "replay_btc_usd": Param(False, type="boolean"),
    },
)
def binance_vision_daily():
    @task
    def plan(ds: str | None = None, params: dict | None = None) -> list[dict]:
        """Return BronzeItem dicts {native_symbol, day, url, key} for this run."""
        from cg_batch.bronze import plan as plan_items
        from cryptoguard_common.config import load_config

        p = params or {}
        items = plan_items(
            load_config(),
            ds=ds,
            symbols=p.get("symbols"),
            dates=p.get("dates"),
            pump_ids=p.get("pump_ids"),
            allow_over_budget=bool(p.get("allow_over_budget")),
            replay_btc_usd=bool(p.get("replay_btc_usd")),
        )
        print(f"planned {len(items)} files")
        return [i.as_dict() for i in items]

    @task(max_active_tis_per_dagrun=4, retries=8, retry_delay=timedelta(hours=1))
    def download_to_bronze(item: dict, ds: str | None = None, ti=None) -> dict:
        """Stream zip → s3://<bucket>/bronze/binance_vision/spot/<dataset>/<SYMBOL>/<date>.zip, verify .CHECKSUM."""
        from airflow.exceptions import AirflowException

        from cg_batch.bronze import BronzeItem, not_published_yet, transfer
        from cg_batch.storage import s3_client
        from cryptoguard_common.config import load_config

        cfg = load_config()
        result = transfer(BronzeItem(**item), s3_client(cfg), cfg["storage"]["bucket"])
        if not_published_yet(result, ds) and ti.try_number <= ti.max_tries:
            raise AirflowException(f"{result['key']}: not on binance.vision yet, retry in 1 h")
        return result  # last try: reported as missing by summarize

    @task
    def summarize(results: list[dict]) -> dict:
        """Counts per status for the run log / data quality (BAT-14). Conflicts fail the run."""
        from cg_batch.bronze import summarize as summarize_results

        summary = summarize_results(list(results))
        print(summary)
        if summary["conflict"]:
            raise AirflowFailException(
                f"Bronze objects with a different sha256: {summary['conflict_keys']}"
            )
        return summary

    @task(outlets=[SILVER_TRADES])
    def silver_trades(results: list[dict], run_id: str | None = None, outlet_events=None) -> None:
        """Run cg_batch.jobs.bronze_to_silver_trades as a SparkApplication for this run's days; wait for it.

        The job publishes only what passes its audit (BAT-16). Success updates the Dataset, with the days, which
        starts data_quality_daily; a failed audit fails this task, so neither gold_features nor that run starts.
        """
        import os

        from airflow.exceptions import AirflowSkipException

        from cg_batch import spark_k8s
        from cg_batch.bronze import silver_args
        from cryptoguard_common.config import load_config

        args = silver_args(list(results))
        if not args:
            raise AirflowSkipException("no trade files in Bronze for this run")
        job = "bronze_to_silver_trades"
        manifest = spark_k8s.spark_application(
            name=spark_k8s.app_name(job, run_id or ""),
            job=job,
            args=args,
            env=spark_k8s.job_env(os.environ),
            executor_memory_overhead=spark_k8s.PYTHON_OVERHEAD,
            **spark_k8s.resources(load_config()),
        )
        spark_k8s.submit_and_wait(manifest)
        outlet_events[SILVER_TRADES].extra = {
            "dates": [v for flag, v in zip(args[::2], args[1::2], strict=True) if flag == "--date"]
        }

    @task
    def gold_features(
        results: list[dict],
        ds: str | None = None,
        params: dict | None = None,
        run_id: str | None = None,
    ) -> None:
        """Run cg_batch.jobs.gold_symbol_features for the same days (BAT-05); export baselines to Redis."""
        import os

        from airflow.exceptions import AirflowSkipException

        from cg_batch import spark_k8s
        from cg_batch.bronze import export_as_of, silver_args
        from cryptoguard_common.config import load_config

        args = silver_args(list(results))
        if not args:
            raise AirflowSkipException("no trade files in Bronze for this run")
        p = params or {}
        as_of = export_as_of(ds, pump_ids=p.get("pump_ids"), dates=p.get("dates"))
        job = "gold_symbol_features"
        manifest = spark_k8s.spark_application(
            name=spark_k8s.app_name(job, run_id or ""),
            job=job,
            args=args + (["--export-as-of", as_of] if as_of else []),
            env=spark_k8s.job_env(os.environ),
            executor_memory_overhead=spark_k8s.PYTHON_OVERHEAD,
            **spark_k8s.resources(load_config()),
        )
        spark_k8s.submit_and_wait(manifest)

    results = download_to_bronze.expand(item=plan())
    summarize(results) >> silver_trades(results) >> gold_features(results)


binance_vision_daily()
