"""silver.trades → gold.symbol_features_1m + gold.symbol_baseline (+ Redis baselines) for a set of days (BAT-05).

    PYTHONPATH=batch/src python -m cg_batch.jobs.gold_symbol_features --date 2020-11-03 [--date ...] \
        [--symbol GTOBTC ...] [--export-as-of 2020-11-03]
    # cluster: submitted by the binance_vision_daily DAG after silver_trades, same days and symbols

1. Trades of each day D and of the detector.baseline_days before it (all exchanges of the symbols).
2. applyInPandas per (symbol, day): cg_batch.gold.symbol_features = cryptoguard_common.features.window_features
   per 60 s tumbling window, for each exchange and the "ALL" branch (the detector's two key_by branches).
3. applyInPandas per (symbol, exchange): baseline as of D from the baseline_days before D, applied to D's
   windows (volume_z, baseline_volume_usd) with the shared volume_zscore.
   Windows with a hole in Binance's trade ids get is_complete = false (incomplete_windows).
4. MERGE both tables (re-running a day replaces its rows, so a later baseline refresh is picked up).
5. --export-as-of: baseline rows of that date → Redis baseline:<symbol>:<exchange>:<hour> (TTL 3 days),
   read by the detector live (as of tomorrow) or during a replay (as of the pump day).
"""

import argparse
import logging
import time
from datetime import date, timedelta

from cg_batch import gold
from cg_batch.spark_io import (
    concat_frames,
    day_predicate,
    merge_into,
    pandas_records,
    spark_schema,
    to_frames,
)
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.reference import symbol_map
from cryptoguard_common.timeutil import US_PER_SECOND, now_us

log = get_logger("cg_batch.jobs.gold_symbol_features")

TRADE_COLUMNS = (
    "symbol",
    "exchange",
    "trade_id",
    "price",
    "qty",
    "quote_qty",
    "quote_qty_usd",
    "taker_side",
    "event_ts_us",
    "source",
)
WINDOW_SECONDS = gold.BASELINE_WINDOW  # 300 s sliding windows come with the stream's P4 work


def input_days(days: list[str], baseline_days: int) -> list[str]:
    """Target days plus the baseline_days before each of them."""
    out = set()
    for d in days:
        day = date.fromisoformat(d)
        out.update((day - timedelta(days=i)).isoformat() for i in range(baseline_days + 1))
    return sorted(out)


def canonical_symbols(symbols: list[str]) -> list[str]:
    """--symbol accepts Binance native (GTOBTC) or canonical (GTO-BTC) names."""
    natives = {
        native: info.symbol for (ex, native), info in symbol_map().items() if ex == "binance"
    }
    return sorted({natives.get(s, s) for s in symbols})


def features_df(trades, computed_at: int, baselines: dict[str, list[dict]] | None = None):
    """Trades → FEATURE_COLUMNS per (symbol, exchange | ALL, window). `baselines` = {day: gold.symbol_baseline
    rows}, when they are already known (stream); the batch job derives them from these features instead."""
    from pyspark.sql import functions as sf

    cols, by_day = gold.FEATURE_COLUMNS, baselines or {}

    def features_fn(pdf):
        trades = pandas_records(pdf)
        recs = gold.symbol_features(
            trades,
            symbol=pdf["symbol"].iloc[0],
            window_seconds=WINDOW_SECONDS,
            computed_at_ts_us=computed_at,
        )
        recs = gold.apply_baseline(recs, by_day.get(pdf["dt"].iloc[0], ()))
        sources = gold.window_sources(trades, window_seconds=WINDOW_SECONDS)
        for r in recs:
            r["source"] = sources[r["exchange"], r["window_start_ts_us"]]
        return concat_frames(to_frames(({k: r[k] for k in cols} for r in recs), cols), cols)

    # Windows never cross a block of 10 windows, so (symbol, day, block) groups give the same rows as (symbol, day)
    # while keeping one pandas group small: a BTCUSDT day (≈ 5M trades) per group, even per hour, OOM-killed the
    # Python worker of a 2 GB executor.
    block_us = WINDOW_SECONDS * 10 * 1_000_000
    return (
        trades.select(*TRADE_COLUMNS)
        .withColumn("dt", sf.date_format(sf.expr("timestamp_micros(event_ts_us)"), "yyyy-MM-dd"))
        .withColumn("block", sf.floor(sf.col("event_ts_us") / sf.lit(block_us)))
        .groupBy("symbol", "dt", "block")
        .applyInPandas(features_fn, spark_schema(cols, extra=()))
    )


def incomplete_windows(trades):
    """Binance trades → (symbol, exchange, window_start_ts_us, gap) per window. gap = trades are missing in it.

    Binance numbers the trades of a symbol 1 by 1, so a jump in trade_id is lost data: inside a window, or between
    two windows (collector down), where both are marked because the lost trades can belong to either. A window with
    a binance_vision row is whole: the published file covers its full day, so days that were not loaded around it
    are no gap. Other exchanges are not checked (id rules not verified).
    shortcut: the very first live minute and the last one before a stop have no trade on the other side to compare
    with; the last one is marked once trades arrive again.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as sf

    trade_id = sf.col("trade_id").cast("bigint")
    window_us = WINDOW_SECONDS * US_PER_SECOND
    by_time = Window.partitionBy("symbol", "exchange").orderBy("window_start_ts_us")
    return (
        trades.where("exchange = 'binance'")
        .withColumn("window_start_ts_us", sf.expr(f"event_ts_us - event_ts_us % {window_us}"))
        .groupBy("symbol", "exchange", "window_start_ts_us")
        .agg(
            sf.count("*").alias("n"),
            sf.min(trade_id).alias("first_id"),
            sf.max(trade_id).alias("last_id"),
            sf.max(sf.col("source") == "binance_vision").alias("published"),
        )
        .withColumn("previous_id", sf.lag("last_id").over(by_time))
        .withColumn("next_id", sf.lead("first_id").over(by_time))
        .selectExpr(
            "symbol",
            "exchange",
            "window_start_ts_us",
            "NOT published AND (last_id - first_id + 1 > n OR coalesce(first_id - previous_id > 1, false)"
            " OR coalesce(next_id - last_id > 1, false)) AS gap",
        )
    )


def mark_incomplete(features, windows):
    """is_complete = false on the features of incomplete_windows() gaps, for the exchange and for "ALL"."""
    from pyspark.sql import functions as sf

    keys = ["symbol", "exchange", "window_start_ts_us"]
    gaps = windows.where("gap")
    gaps = gaps.unionByName(gaps.withColumn("exchange", sf.lit(gold.ALL_EXCHANGES)))
    return (
        features.join(sf.broadcast(gaps), keys, "left")
        .withColumn("is_complete", sf.col("is_complete") & sf.col("gap").isNull())
        .select(*features.columns)
    )


def merge_features(spark, catalog: str, features, days: list[str]) -> int:
    """FEATURE_COLUMNS rows → MERGE gold.symbol_features_1m (a recomputed window replaces the old row)."""
    from pyspark.sql import functions as sf

    keys = ("symbol", "exchange", "window_seconds", "window_start_ts_us")
    return merge_into(
        spark,
        f"{catalog}.gold.symbol_features_1m",
        features.withColumn("window_start", sf.expr("timestamp_micros(window_start_ts_us)")),
        " AND ".join(f"t.{k} = s.{k}" for k in keys)
        + " AND "
        + day_predicate("t.window_start", days),
        when_matched="WHEN MATCHED THEN UPDATE SET *",
    )


def export_baselines(redis_client, rows: list[dict]) -> int:
    pipe = redis_client.pipeline(transaction=False)
    for r in rows:
        key = gold.redis_baseline_key(r["symbol"], r["exchange"], r["hour_of_day"])
        pipe.set(key, gold.redis_baseline_value(r), ex=gold.BASELINE_TTL_SECONDS)
    pipe.execute()
    return len(rows)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="silver.trades → gold features + baselines")
    parser.add_argument("--date", action="append", required=True, help="YYYY-MM-DD (repeatable)")
    parser.add_argument("--symbol", action="append", default=[], help="native or canonical symbol")
    parser.add_argument("--export-as-of", default=None, help="YYYY-MM-DD baseline → Redis")
    args = parser.parse_args(argv)
    days = sorted({date.fromisoformat(d).isoformat() for d in args.date})
    export_as_of = date.fromisoformat(args.export_as_of) if args.export_as_of else None

    from pyspark.sql import functions as sf

    started = time.monotonic()
    cfg = load_config()
    catalog = cfg["iceberg"]["catalog_name"]
    baseline_days = int(cfg["detector"]["baseline_days"])
    symbols = canonical_symbols(args.symbol)
    computed_at = now_us()
    spark = get_spark("cg-gold-symbol-features", cfg)

    extra_day = [export_as_of.isoformat()] if export_as_of else []
    read_days = input_days(days + extra_day, baseline_days)
    silver_trades = spark.table(f"{catalog}.silver.trades")
    if symbols:
        silver_trades = silver_trades.where(sf.col("symbol").isin(symbols))
    trades = silver_trades.where(day_predicate("event_ts", read_days))
    # the day after a target day too: a gap across midnight shows only in its first trades
    next_days = {(date.fromisoformat(d) + timedelta(days=1)).isoformat() for d in days}
    windows = incomplete_windows(
        silver_trades.where(day_predicate("event_ts", sorted(next_days.union(read_days))))
    )
    feature_cols = gold.FEATURE_COLUMNS
    feature_schema = spark_schema(feature_cols, extra=())
    features = mark_incomplete(features_df(trades, computed_at), windows).persist()
    target_days = [date.fromisoformat(d) for d in days]

    def baseline_parts(pdf):
        return gold.features_with_baselines(
            pandas_records(pdf),
            days=target_days,
            baseline_days=baseline_days,
            export_as_of=export_as_of,
        )

    def with_baseline_fn(pdf):
        return concat_frames(to_frames(baseline_parts(pdf)[0], feature_cols), feature_cols)

    def baseline_fn(pdf):
        cols = gold.BASELINE_COLUMNS
        rows = [r | {"as_of_date": r["as_of_date"].isoformat()} for r in baseline_parts(pdf)[1]]
        return concat_frames(to_frames(rows, cols), cols)

    grouped = features.groupBy("symbol", "exchange")
    out_features = grouped.applyInPandas(with_baseline_fn, feature_schema)
    baselines = (
        grouped.applyInPandas(baseline_fn, spark_schema(gold.BASELINE_COLUMNS, extra=()))
        .withColumn("as_of_date", sf.to_date("as_of_date"))
        .persist()
    )

    merged = merge_features(spark, catalog, out_features, days)
    base_keys = ("symbol", "exchange", "hour_of_day", "as_of_date")
    merge_into(
        spark,
        f"{catalog}.gold.symbol_baseline",
        baselines,
        " AND ".join(f"t.{k} = s.{k}" for k in base_keys),
        when_matched="WHEN MATCHED THEN UPDATE SET *",
    )

    written = spark.table(f"{catalog}.gold.symbol_features_1m").where(
        day_predicate("window_start", days)
    )
    if symbols:
        written = written.where(sf.col("symbol").isin(symbols))
    stats = (
        written.groupBy(sf.date_format("window_start", "yyyy-MM-dd").alias("dt"), "exchange")
        .agg(
            sf.count("*").alias("windows"),
            sf.sum(sf.col("volume_z").isNotNull().cast("long")).alias("with_volume_z"),
            sf.round(sf.max("volume_z"), 2).alias("max_volume_z"),
        )
        .orderBy("dt", "exchange")
        .collect()
    )
    exported = 0
    if export_as_of is not None:
        import redis

        rows = [
            r.asDict()
            for r in baselines.where(sf.col("as_of_date") == sf.lit(export_as_of)).collect()
        ]
        exported = export_baselines(redis.Redis.from_url(cfg["redis"]["url"]), rows)
    baselines.unpersist()
    features.unpersist()
    log_kv(
        log,
        logging.INFO,
        "gold features merged",
        job="gold_symbol_features",
        days=days,
        symbols=symbols,
        rows_in=sum(s["windows"] for s in stats),
        rows_out=merged,
        rows_rejected=0,
        redis_exported=exported,
        export_as_of=args.export_as_of,
        by_day=[s.asDict() for s in stats],
        duration_s=round(time.monotonic() - started, 1),
    )
    spark.stop()


if __name__ == "__main__":
    main()
