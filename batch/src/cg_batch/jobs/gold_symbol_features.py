"""Aggregates cg.silver.trades into cg.gold.symbol_features_1m and pushes Redis baselines (BAT-05)."""

from __future__ import annotations

import argparse
import json
import math
import statistics
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from typing import Any

from cg_batch.s3 import validate_date_str
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.features import volume_zscore, window_features
from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import floor_to_window, now_us

log = get_logger("cg_batch.jobs.gold_symbol_features")


def _hour_of_week(ts_us: int) -> int:
    dt = datetime.fromtimestamp(ts_us / 1_000_000.0, tz=timezone.utc)
    return dt.weekday() * 24 + dt.hour


def _hour_of_day(ts_us: int) -> int:
    return datetime.fromtimestamp(ts_us / 1_000_000.0, tz=timezone.utc).hour


def aggregate_trades_to_minute_features(
    trades: Iterable[Mapping[str, Any]],
    window_seconds: int = 60,
    baselines: Mapping[tuple[str, str, int], tuple[float, float, int]] | None = None,
) -> list[dict[str, Any]]:
    """Aggregate canonical trades into SymbolFeatures1m dicts using cryptoguard_common.features."""
    grouped: dict[tuple[str, str, int], list[Mapping[str, Any]]] = defaultdict(list)
    for tr in trades:
        ex = str(tr["exchange"]).strip().lower()
        sym = str(tr["symbol"]).strip().upper()
        ts_us = int(tr["event_ts_us"])
        w_start = floor_to_window(ts_us, window_seconds)
        grouped[(ex, sym, w_start)].append(tr)

    computed_us = now_us()
    rows: list[dict[str, Any]] = []
    for (ex, sym, w_start), items in sorted(grouped.items()):
        feats = window_features(
            items,
            symbol=sym,
            exchange=ex,
            window_seconds=window_seconds,
            window_start_ts_us=w_start,
            computed_at_ts_us=computed_us,
        )
        if feats is None:
            continue
        how = _hour_of_week(w_start)
        if baselines and (ex, sym, how) in baselines:
            mean_usd, std_usd, _n = baselines[(ex, sym, how)]
            feats["baseline_volume_usd"] = round(float(mean_usd), 4)
            z = volume_zscore(feats["volume_usd"], mean_usd, std_usd)
            feats["volume_z"] = round(z, 6) if z is not None else None
        rows.append(feats)
    return rows


def compute_hour_of_week_baselines(
    feature_rows: Iterable[Mapping[str, Any]],
) -> dict[tuple[str, str, int], tuple[float, float, int]]:
    buckets: dict[tuple[str, str, int], list[float]] = defaultdict(list)
    for row in feature_rows:
        vol = row.get("volume_usd")
        if vol is None:
            continue
        ex = str(row["exchange"]).strip().lower()
        sym = str(row["symbol"]).strip().upper()
        how = _hour_of_week(int(row["window_start_ts_us"]))
        buckets[(ex, sym, how)].append(float(vol))

    out: dict[tuple[str, str, int], tuple[float, float, int]] = {}
    for key, vals in buckets.items():
        mean = sum(vals) / len(vals)
        std = statistics.pstdev(vals) if len(vals) > 1 else max(1.0, 0.25 * mean)
        out[key] = (round(mean, 4), round(math.sqrt(std**2) if std > 0 else 1.0, 4), len(vals))
    return out


def push_baselines_to_redis(
    baselines: Mapping[tuple[str, str, int], tuple[float, float, int]],
    cfg: dict[str, Any] | None = None,
) -> int:
    import redis  # type: ignore[import-untyped]

    cfg = cfg or load_config()
    r = redis.Redis.from_url(cfg["redis"]["url"], decode_responses=True)
    count = 0
    for (ex, sym, how), (mean_usd, std_usd, n) in baselines.items():
        payload = json.dumps({"mean_usd": mean_usd, "std_usd": std_usd, "n": n})
        r.set(f"baseline:{ex}:{sym}:{how}", payload, ex=14 * 86400)
        r.set(f"baseline:{sym}:{ex}:{how % 24}", payload, ex=14 * 86400)
        count += 1
    return count


def run_gold_symbol_features(date_str: str, push_redis: bool = True) -> int:
    from pyspark.sql import functions as F

    d = validate_date_str(date_str)
    cfg = load_config()
    spark = get_spark(f"cg-gold-features-{d}", cfg)
    df = spark.table("cg.silver.trades").filter(F.to_date("event_ts") == F.lit(d))
    trades = [r.asDict(recursive=True) for r in df.collect()]
    feats = aggregate_trades_to_minute_features(trades)
    if not feats:
        return 0
    baselines = compute_hour_of_week_baselines(feats)
    feats = aggregate_trades_to_minute_features(trades, baselines=baselines)
    for f in feats:
        f["window_start"] = datetime.fromtimestamp(f["window_start_ts_us"] / 1_000_000.0, tz=timezone.utc)
    spark.createDataFrame(feats).writeTo("cg.gold.symbol_features_1m").overwritePartitions()
    if push_redis:
        push_baselines_to_redis(baselines, cfg=cfg)
    return len(feats)


def main() -> None:
    parser = argparse.ArgumentParser(description="Compute gold.symbol_features_1m + Redis baselines.")
    parser.add_argument("--date", required=True)
    parser.add_argument("--no-redis", action="store_true")
    args = parser.parse_args()
    cnt = run_gold_symbol_features(args.date, push_redis=not args.no_redis)
    log.info("wrote %d gold.symbol_features_1m rows", cnt)


if __name__ == "__main__":
    main()
