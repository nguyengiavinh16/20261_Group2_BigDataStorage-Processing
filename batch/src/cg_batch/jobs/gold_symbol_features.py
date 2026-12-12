"""cg.silver.trades -> cg.gold.symbol_features_1m & cg.gold.symbol_baseline (+ Redis export) (BAT-05).

Uses cryptoguard_common.features.window_features and volume_zscore so batch features
match streaming detector (R3) parity (DET-02).
"""

from __future__ import annotations

import argparse
import math
import time
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import date, datetime, timedelta
from typing import Any

from cg_batch.bronze_store import validate_date_str
from cg_batch.exports import (
    export_baselines_to_redis,
    get_redis_client,
    hour_of_day,
    redis_baseline_key,
)
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.features import volume_zscore, window_features
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.timeutil import US_PER_SECOND, UTC, floor_to_window

log = get_logger("cg_batch.jobs.gold_symbol_features")

MIN_BASELINE_WINDOWS = 2


def _resolve_baseline(
    baselines: Mapping[Any, Mapping[str, Any]] | None,
    symbol: str,
    exchange: str,
    hour: int,
) -> tuple[float | None, float | None]:
    if not baselines:
        return None, None
    row = baselines.get((symbol, exchange, hour)) or baselines.get(
        redis_baseline_key(symbol, exchange, hour)
    )
    if row is None:
        return None, None
    n_win = row.get("n_windows", 0)
    mean = row.get("mean_volume_usd")
    std = row.get("std_volume_usd")
    if (
        isinstance(n_win, bool)
        or not isinstance(n_win, int)
        or n_win < MIN_BASELINE_WINDOWS
        or mean is None
        or std is None
        or float(mean) <= 0
    ):
        return None, None
    return float(mean), float(std)


def compute_symbol_features_1m(
    trades: Iterable[Mapping[str, Any]],
    *,
    computed_at_ts_us: int,
    baselines: Mapping[Any, Mapping[str, Any]] | None = None,
    window_seconds: int = 60,
    replay_run_id: str | None = None,
) -> list[dict[str, Any]]:
    """Aggregate canonical trades into validated SymbolFeatures1m v1 dicts (per exchange + ALL)."""
    by_venue: dict[tuple[str, str, int], list[dict[str, Any]]] = defaultdict(list)
    by_all: dict[tuple[str, int], list[dict[str, Any]]] = defaultdict(list)

    for raw in trades:
        row = dict(raw)
        w_start = floor_to_window(int(row["event_ts_us"]), window_seconds)
        symbol = str(row["symbol"])
        exchange = str(row["exchange"])
        by_venue[(symbol, exchange, w_start)].append(row)
        by_all[(symbol, w_start)].append(row)

    results: list[dict[str, Any]] = []

    def _emit(symbol: str, exchange: str, w_start: int, group: list[dict[str, Any]]) -> None:
        ordered = sorted(
            group,
            key=lambda t: (
                int(t["event_ts_us"]),
                str(t["trade_id"]),
                str(t["exchange"]),
                str(t.get("event_id", "")),
            ),
        )
        feat = window_features(
            ordered,
            symbol=symbol,
            exchange=exchange,
            window_seconds=window_seconds,
            window_start_ts_us=w_start,
            computed_at_ts_us=computed_at_ts_us,
            is_complete=True,
            replay_run_id=replay_run_id,
        )
        if feat is None:
            return
        hr = hour_of_day(w_start)
        mean, std = _resolve_baseline(baselines, symbol, exchange, hr)
        if mean is not None and std is not None:
            z = volume_zscore(feat["volume_usd"], mean, std)
            feat["baseline_volume_usd"] = mean
            feat["volume_z"] = z if (z is not None and math.isfinite(z)) else None
        validate(feat, "symbol_features_1m.v1")
        results.append(feat)

    for (symbol, exchange, w_start), group in sorted(by_venue.items()):
        _emit(symbol, exchange, w_start, group)

    for (symbol, w_start), group in sorted(by_all.items()):
        _emit(symbol, "ALL", w_start, group)

    results.sort(key=lambda r: (r["window_start_ts_us"], r["symbol"], r["exchange"]))
    return results


def compute_symbol_baselines(
    feature_rows: Iterable[Mapping[str, Any]],
    *,
    as_of_date: str,
    baseline_days: int = 7,
) -> list[dict[str, Any]]:
    """Compute hourly volume_usd mean/std per (symbol, exchange, hour_of_day) over trailing days."""
    end_d = date.fromisoformat(validate_date_str(as_of_date))
    start_d = end_d - timedelta(days=max(1, int(baseline_days)) - 1)
    grouped: dict[tuple[str, str, int], list[float]] = defaultdict(list)

    for row in feature_rows:
        vol = row.get("volume_usd")
        if vol is None or isinstance(vol, bool):
            continue
        vol_f = float(vol)
        if not math.isfinite(vol_f) or vol_f < 0:
            continue
        w_start = int(row["window_start_ts_us"])
        w_dt = datetime.fromtimestamp(w_start // US_PER_SECOND, tz=UTC)
        w_date = w_dt.date()
        if w_date < start_d or w_date > end_d:
            continue
        grouped[(str(row["symbol"]), str(row["exchange"]), w_dt.hour)].append(vol_f)

    baselines: list[dict[str, Any]] = []
    for (symbol, exchange, hr), vals in sorted(grouped.items()):
        n = len(vals)
        mean = sum(vals) / n
        var = sum((x - mean) ** 2 for x in vals) / n
        baselines.append(
            {
                "symbol": symbol,
                "exchange": exchange,
                "hour_of_day": hr,
                "mean_volume_usd": mean,
                "std_volume_usd": math.sqrt(var),
                "n_windows": n,
                "baseline_days": int(baseline_days),
                "as_of_date": end_d.isoformat(),
            }
        )
    return baselines


def run_gold_symbol_features(
    date_str: str,
    *,
    baseline_days: int | None = None,
    export_redis: bool = True,
    cfg: dict | None = None,
) -> dict[str, Any]:
    from pyspark.sql import functions as F  # noqa: N812

    t0 = time.monotonic()
    c = cfg or load_config()
    d = validate_date_str(date_str)
    b_days = int(baseline_days or c.get("detector", {}).get("baseline_days", 7))
    spark = get_spark(f"cg-gold-features-{d}", c)

    trades_df = spark.sql(
        f"""
        SELECT event_id, exchange, symbol, base, quote, native_symbol, trade_id,
               price, qty, quote_qty, quote_qty_usd, taker_side, event_ts_us, ingest_ts_us
        FROM cg.silver.trades
        WHERE to_date(event_ts) = DATE '{d}'
        """
    )
    trade_rows = [r.asDict() for r in trades_df.collect()]

    prior_date = (date.fromisoformat(d) - timedelta(days=1)).isoformat()
    base_df = spark.sql(
        f"""
        SELECT symbol, exchange, hour_of_day, mean_volume_usd, std_volume_usd, n_windows, as_of_date
        FROM cg.gold.symbol_baseline
        WHERE as_of_date = DATE '{prior_date}'
        """
    )
    baselines_map: dict[tuple[str, str, int], dict[str, Any]] = {}
    for br in base_df.collect():
        bd = br.asDict()
        bd["as_of_date"] = str(bd["as_of_date"])
        baselines_map[(str(bd["symbol"]), str(bd["exchange"]), int(bd["hour_of_day"]))] = bd

    computed_at = int(time.time() * US_PER_SECOND)
    feat_rows = compute_symbol_features_1m(
        trade_rows,
        computed_at_ts_us=computed_at,
        baselines=baselines_map,
    )

    if feat_rows:
        iceberg_feats = [
            {k: v for k, v in r.items() if k not in ("schema_version", "replay_run_id")}
            for r in feat_rows
        ]
        fdf = spark.createDataFrame(iceberg_feats).withColumn(
            "window_start", F.timestamp_micros(F.col("window_start_ts_us"))
        )
        fdf.createOrReplaceTempView("_stg_gold_symbol_features")
        spark.sql(
            """
            MERGE INTO cg.gold.symbol_features_1m AS t
            USING _stg_gold_symbol_features AS s
            ON t.symbol = s.symbol
               AND t.exchange = s.exchange
               AND t.window_seconds = s.window_seconds
               AND t.window_start_ts_us = s.window_start_ts_us
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    start_hist = (date.fromisoformat(d) - timedelta(days=max(1, b_days) - 1)).isoformat()
    hist_df = spark.sql(
        f"""
        SELECT symbol, exchange, window_start_ts_us, volume_usd
        FROM cg.gold.symbol_features_1m
        WHERE to_date(window_start) BETWEEN DATE '{start_hist}' AND DATE '{d}'
        """
    )
    hist_rows = [r.asDict() for r in hist_df.collect()]
    base_rows = compute_symbol_baselines(hist_rows, as_of_date=d, baseline_days=b_days)

    redis_written = 0
    if base_rows:
        bdf = spark.createDataFrame(base_rows).withColumn(
            "as_of_date", F.to_date(F.col("as_of_date"))
        )
        bdf.createOrReplaceTempView("_stg_gold_symbol_baseline")
        spark.sql(
            """
            MERGE INTO cg.gold.symbol_baseline AS t
            USING _stg_gold_symbol_baseline AS s
            ON t.symbol = s.symbol
               AND t.exchange = s.exchange
               AND t.hour_of_day = s.hour_of_day
               AND t.as_of_date = s.as_of_date
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        if export_redis:
            redis_written = export_baselines_to_redis(base_rows, get_redis_client(c))

    summary = {
        "job": "gold_symbol_features",
        "date": d,
        "rows_in": len(trade_rows),
        "features_out": len(feat_rows),
        "baselines_out": len(base_rows),
        "redis_exported": redis_written,
        "duration_s": round(time.monotonic() - t0, 3),
    }
    log_kv(log, 20, "gold_symbol_features complete", **summary)
    return summary


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build cg.gold.symbol_features_1m & symbol_baseline")
    parser.add_argument("--date", required=True, help="UTC date YYYY-MM-DD")
    parser.add_argument("--baseline-days", type=int, default=None)
    parser.add_argument("--no-redis", action="store_true", help="Skip Redis baseline export")
    args = parser.parse_args(argv)
    run_gold_symbol_features(
        args.date, baseline_days=args.baseline_days, export_redis=not args.no_redis
    )


if __name__ == "__main__":
    main()
