"""Manual: one AWS Public Blockchain ETH day → Bronze (tracked tokens) → silver.onchain_transfers (BAT-07)
→ gold.wallet_edges, gold.wallet_risk + Redis/Mongo export (BAT-08/09).

Logic lives in cg_batch.onchain / cg_batch.jobs.onchain_transfers (unit-tested); this file only wires tasks.
- No schedule: the local budget is one ETH day (config data_budget.max_eth_days, ≈ 352 MB read from AWS).
  Trigger with {"dates": ["2026-11-20"]}; without params the run's logical date is used.
- ETHUSDT 1m klines of D-1 and D are archived first (≈ 75 KB/day) so amount_usd of WETH can be priced.
- The AWS file is read by the Spark job itself (anonymous s3a), never by the Airflow worker.
"""

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param


@dag(
    dag_id="aws_eth_transfers_daily",
    schedule=None,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["cryptoguard", "onchain", "R4"],
    params={
        "dates": Param(None, type=["null", "array"], description="YYYY-MM-DD, default: run date"),
        "allow_over_budget": Param(False, type="boolean"),
    },
)
def aws_eth_transfers_daily():
    @task
    def plan(ds: str | None = None, params: dict | None = None) -> dict:
        from cg_batch.bronze import make_item
        from cg_batch.jobs.onchain_transfers import check_budget, price_days
        from cryptoguard_common.config import load_config

        cfg = load_config()
        p = params or {}
        days = sorted(set(p.get("dates") or [ds]))
        check_budget(days, cfg, bool(p.get("allow_over_budget")))
        klines = [make_item(cfg, "ETHUSDT", d, "klines_1m").as_dict() for d in price_days(days)]
        return {"days": days, "klines": klines, "over_budget": bool(p.get("allow_over_budget"))}

    @task
    def klines(planned: dict) -> list[dict]:
        from cg_batch.bronze import BronzeItem, transfer
        from cg_batch.storage import s3_client
        from cryptoguard_common.config import load_config

        cfg = load_config()
        s3 = s3_client(cfg)
        out = [transfer(BronzeItem(**i), s3, cfg["storage"]["bucket"]) for i in planned["klines"]]
        print([(r["key"], r["status"]) for r in out])
        return out

    @task
    def silver_onchain(planned: dict, results: list[dict], run_id: str | None = None) -> None:
        import os

        from cg_batch import spark_k8s
        from cryptoguard_common.config import load_config

        args = [a for d in planned["days"] for a in ("--date", d)]
        args += ["--allow-over-budget"] if planned["over_budget"] else []
        job = "onchain_transfers"
        manifest = spark_k8s.spark_application(
            name=spark_k8s.app_name(job, run_id or ""),
            job=job,
            args=args,
            env=spark_k8s.job_env(os.environ),
            **spark_k8s.resources(load_config()),
        )
        spark_k8s.submit_and_wait(manifest)

    @task
    def wallet_graph(planned: dict, run_id: str | None = None) -> None:
        """BAT-08/09 on the newest day (graph.window_days back), then Redis/Mongo export."""
        import os

        from cg_batch import spark_k8s
        from cryptoguard_common.config import load_config

        job = "wallet_graph"
        manifest = spark_k8s.spark_application(
            name=spark_k8s.app_name(job, run_id or ""),
            job=job,
            args=["--date", planned["days"][-1]],
            env=spark_k8s.job_env(os.environ),
            **spark_k8s.resources(load_config()),
        )
        spark_k8s.submit_and_wait(manifest)

    planned = plan()
    silver_onchain(planned, klines(planned)) >> wallet_graph(planned)


aws_eth_transfers_daily()
