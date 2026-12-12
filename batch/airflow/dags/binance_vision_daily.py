"""Daily: download data.binance.vision trades for the watchlist -> Bronze -> cg.silver.trades (BAT-03/BAT-04).

- Idempotent & incremental: skips files already in Bronze, MERGE INTO cg.silver.trades.
- Bounded: respects config data_budget (max_symbols).
- Heavy Spark work is submitted via SparkApplication manifest (Spark Kubernetes Operator), not in Airflow worker.
"""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow.decorators import dag, task

    _HAS_AIRFLOW = True
except ImportError:  # pragma: no cover - fallback when testing outside Airflow container
    _HAS_AIRFLOW = False

    class _TaskStub:
        def __init__(self, fn):
            self._fn = fn

        def __call__(self, *args, **kwargs):
            return self._fn(*args, **kwargs)

        def expand(self, **_kwargs):
            return []

    def task(fn):
        return _TaskStub(fn)

    def dag(**_kwargs):
        def _wrap(fn):
            return fn
        return _wrap


from _spark_app import build_spark_application_spec, submit_spark_application

from cg_batch.ingest.binance_vision import (
    build_binance_vision_url,
    ingest_binance_vision_day,
)
from cryptoguard_common.config import load_config
from cryptoguard_common.reference import native_symbols


def build_plan(date_str: str, cfg: dict | None = None) -> list[dict]:
    """Return [{symbol, date, url, checksum_url}] respecting data_budget.max_symbols."""
    c = cfg or load_config()
    max_sym = int(c.get("data_budget", {}).get("max_symbols", 10))
    syms = native_symbols("binance", c["symbols"]["watchlist"])[:max_sym]
    items = []
    for sym in syms:
        url = build_binance_vision_url("trades", sym, date_str)
        items.append({"symbol": sym, "date": date_str, "url": url, "checksum_url": f"{url}.CHECKSUM"})
    return items


@dag(
    dag_id="binance_vision_daily",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["cryptoguard", "bronze", "silver", "R4"],
)
def binance_vision_daily():
    @task
    def plan(ds: str | None = None) -> list[dict]:
        assert ds is not None
        return build_plan(ds)

    @task
    def download_to_bronze(item: dict) -> dict:
        return ingest_binance_vision_day(
            item["date"], symbols=[item["symbol"]], datasets=("trades", "klines_1m")
        )

    @task
    def bronze_to_silver(results: list[dict], ds: str | None = None) -> dict:
        date_str = ds or (results[0]["date"] if results else datetime.utcnow().strftime("%Y-%m-%d"))
        trades_spec = build_spark_application_spec(
            name=f"cg-silver-trades-{date_str}",
            main_module_path="local:///app/batch/src/cg_batch/jobs/bronze_to_silver_trades.py",
            arguments=["--date", date_str],
        )
        price_spec = build_spark_application_spec(
            name=f"cg-silver-price-{date_str}",
            main_module_path="local:///app/batch/src/cg_batch/jobs/silver_minute_price.py",
            arguments=["--date", date_str],
        )
        return {
            "trades": submit_spark_application(trades_spec),
            "minute_price": submit_spark_application(price_spec),
        }

    bronze_to_silver(download_to_bronze.expand(item=plan()))


if _HAS_AIRFLOW:
    binance_vision_daily()
