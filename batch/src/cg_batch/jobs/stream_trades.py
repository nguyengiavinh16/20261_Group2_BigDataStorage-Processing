"""Kafka canonical.trades.v1 → Silver/Gold within a minute, Spark Structured Streaming (BAT-15).

    # host: process what is in Kafka now, then stop
    PYTHONPATH=batch/src python -m cg_batch.jobs.stream_trades --available-now [--with onchain --with orderbook]
    # cluster, always on: kubectl apply -f batch/k8s/stream-trades.sparkapplication.yaml

Two queries on the same topic, each with its own offsets and checkpoint:

`trades` (foreachBatch, no Spark state): every trigger
1. parse + validate each message (cg_batch.stream) → bad ones to silver.trades_quarantine,
2. fill quote_qty_usd from the current silver.minute_price (stream–static join),
3. MERGE silver.trades on event_id. The table is the dedup state, so a duplicate is caught however late it is,
   and a micro-batch replayed after a crash changes nothing: at-least-once delivery, exactly-once result,
4. recompute from Silver every 1-minute window the batch touched → MERGE gold.symbol_features_1m. A late trade
   therefore corrects its window instead of being dropped. The current minute is provisional: its row has
   window_end_ts_us > computed_at_ts_us until the next trigger. Windows on both sides of a hole in Binance's
   trade ids (outage, restart) get is_complete = false; loading that day from binance.vision sets them back.

`stream_quality` (event-time watermark + state store): per minute, exchange and symbol, how many messages,
duplicates, missing Binance trade ids and how much lag → append to gold.stream_quality_1m once the watermark
(detector.allowed_lateness_seconds) closes the minute. Later events are dropped here and only here; every
progress line logs how many (minute, exchange, symbol) groups that hit (`late_groups_dropped`).

Opt-in (`--with`), same driver so that one JVM serves every live flow: `onchain` (cg_batch.jobs.stream_onchain,
canonical.onchain_transfers.v1 → silver.onchain_transfers) and `orderbook` (cg_batch.jobs.stream_orderbook,
raw.depth.binance.v1 → silver.orderbook_snapshots).

All write to tables the batch jobs also write: Iceberg serializes the commits, the loser fails and is retried
(checkpoint here, Airflow there).
"""

import argparse
import logging
import time

from cg_batch import gold, silver, stream
from cg_batch.jobs.gold_symbol_features import (
    WINDOW_SECONDS,
    features_df,
    incomplete_windows,
    input_days,
    mark_incomplete,
    merge_features,
)
from cg_batch.spark_io import day_predicate, merge_into, pandas_records, spark_schema, to_frames
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.timeutil import US_PER_SECOND, now_us

log = get_logger("cg_batch.jobs.stream_trades")

TOPIC = "canonical.trades.v1"
WINDOW_US = WINDOW_SECONDS * US_PER_SECOND
ROCKSDB = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"


def _onchain():
    from cg_batch.jobs import stream_onchain

    return stream_onchain


def _orderbook():
    from cg_batch.jobs import stream_orderbook

    return stream_orderbook


EXTRA_QUERIES = {
    "onchain": _onchain,
    "orderbook": _orderbook,
}  # lazy: those modules import this one


def parse(messages, max_future_seconds: int):
    """Kafka rows (batch or streaming) → STREAM_FIELDS."""

    def fn(batches):
        for pdf in batches:
            recs = stream.stream_records(pandas_records(pdf), max_future_seconds=max_future_seconds)
            yield from to_frames(recs, stream.STREAM_FIELDS)

    return kafka_rows(messages).mapInPandas(fn, spark_schema(stream.STREAM_FIELDS, extra=()))


def kafka_rows(messages):
    """Kafka source rows → {value, *stream.KAFKA_FIELDS}, the input of every stream.*_record."""
    return messages.selectExpr(
        "CAST(value AS STRING) AS value",
        "topic",
        "partition AS kafka_partition",
        "offset AS kafka_offset",
        "unix_micros(timestamp) AS kafka_ts_us",
    )


def reject_counts(records) -> dict:
    """{reject_reason: rows} of parsed records; valid rows are counted under None."""
    return {r[0]: r[1] for r in records.groupBy("reject_reason").count().collect()}


def quarantine(spark, catalog: str, records) -> None:
    """Rejected records (any topic) → silver.trades_quarantine, idempotent on (topic, partition, offset)."""
    from pyspark.sql import functions as sf

    bad = records.where("reject_reason IS NOT NULL").select(
        *stream.QUARANTINE_FIELDS, sf.expr("timestamp_micros(kafka_ts_us)").alias("kafka_ts")
    )
    merge_into(
        spark,
        f"{catalog}.silver.trades_quarantine",
        bad,
        " AND ".join(f"t.{k} = s.{k}" for k in stream.KAFKA_FIELDS),
    )


def load_batch(messages, batch_id: int, cfg: dict) -> dict:
    """One micro-batch of the `trades` query (see the module docstring). Idempotent."""
    from pyspark.sql import functions as sf

    started = time.monotonic()
    spark = messages.sparkSession  # the query runs in its own clone of the session
    catalog = cfg["iceberg"]["catalog_name"]
    records = parse(messages, int(cfg["stream_lakehouse"]["max_future_seconds"])).persist()
    late_us = int(cfg["detector"]["allowed_lateness_seconds"]) * US_PER_SECOND
    counts = {
        r["reject_reason"]: r
        for r in records.groupBy("reject_reason")
        .agg(
            sf.count("*").alias("n"),
            sf.sum((sf.col("kafka_ts_us") - sf.col("event_ts_us") > late_us).cast("long")).alias(
                "late"
            ),
        )
        .collect()
    }
    n_valid = counts[None]["n"] if None in counts else 0
    out = {
        "rows_in": sum(r["n"] for r in counts.values()),
        "rejected": {reason: r["n"] for reason, r in counts.items() if reason},
        "late": counts[None]["late"] if None in counts else 0,
        "inserted": 0,
        "windows": 0,
    }
    if out["rejected"]:
        quarantine(spark, catalog, records)
    if n_valid:
        trades = (
            records.where("reject_reason IS NULL")
            .dropDuplicates(["event_id"])
            .select(*silver.TRADE_FIELDS)
            .withColumn("event_ts", sf.expr("timestamp_micros(event_ts_us)"))
            .persist()
        )
        days = sorted(
            r[0]
            for r in trades.select(sf.date_format("event_ts", "yyyy-MM-dd")).distinct().collect()
        )
        out["duplicates_in_batch"] = n_valid - trades.count()
        out["inserted"] = merge_into(
            spark,
            f"{catalog}.silver.trades",
            with_usd(spark, catalog, trades, days),
            "t.event_id = s.event_id AND " + day_predicate("t.event_ts", days),
        )
        out["windows"] = refresh_windows(
            spark, catalog, trades, int(cfg["detector"]["baseline_days"])
        )
        trades.unpersist()
    records.unpersist()
    log_kv(
        log,
        logging.WARNING if out["rejected"] else logging.INFO,
        "micro-batch merged",
        job="stream_trades",
        batch_id=batch_id,
        duration_s=round(time.monotonic() - started, 1),
        **out,
    )
    return out


def with_usd(spark, catalog: str, trades, days: list[str]):
    """Same conversion as silver.usd_notional; no price yet → null, filled by bronze_to_silver_trades later."""
    from pyspark.sql import functions as sf

    prices = (
        spark.table(f"{catalog}.silver.minute_price")
        .where(day_predicate("minute_ts", days))
        .select(sf.col("asset").alias("quote"), "minute_ts_us", "price_usd")
    )
    return (
        trades.withColumn("minute_ts_us", window_start())
        .join(sf.broadcast(prices), ["quote", "minute_ts_us"], "left")
        .withColumn("quote_qty_usd", sf.expr("coalesce(quote_qty_usd, quote_qty * price_usd)"))
        .select(*trades.columns)
    )


def window_start():
    from pyspark.sql import functions as sf

    return sf.col("event_ts_us") - sf.col("event_ts_us") % WINDOW_US


def previous_windows(spark, catalog: str, first: dict[str, int], lookback_days: int) -> dict:
    """{symbol: up to two Binance windows already in Gold before first[symbol], oldest first}."""
    from pyspark.sql import functions as sf

    out: dict[str, list[int]] = {}
    # older days are read only for symbols that need them (first start, restart, just after midnight)
    for back in (0, lookback_days):
        todo = {s: w for s, w in first.items() if len(out.get(s, ())) < 2}
        if not todo:
            break
        days = input_days(sorted({gold.utc_date(w).isoformat() for w in todo.values()}), back)
        rows = (
            spark.table(f"{catalog}.gold.symbol_features_1m")
            .where(day_predicate("window_start", days))
            .where((sf.col("exchange") == "binance") & sf.col("symbol").isin(list(todo)))
            .select("symbol", "window_start_ts_us")
            .collect()
        )
        for s, w in todo.items():
            out[s] = sorted(r[1] for r in rows if r[0] == s and r[1] < w)[-2:]
    return out


def refresh_windows(spark, catalog: str, trades, lookback_days: int) -> int:
    """Recompute the windows of `trades` from everything Silver holds for them; returns how many.

    The Binance windows right before and after them are recomputed too: these trades can open a gap there
    (restart after an outage) or close one (late trades), which changes is_complete.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as sf

    in_silver = spark.table(f"{catalog}.silver.trades")
    first = {
        r[0]: r[1]
        for r in trades.where("exchange = 'binance'")
        .groupBy("symbol")
        .agg(sf.min(window_start()))
        .collect()
    }
    scope = ["false"]
    for s, before in previous_windows(spark, catalog, first, lookback_days).items():
        start = min([*before, first[s]])
        scope.append(f"(symbol = '{s}' AND event_ts >= timestamp_micros({start}))")
    windows = incomplete_windows(in_silver.where(" OR ".join(scope))).persist()
    loaded = trades.select("symbol", window_start().alias("w")).distinct()
    by_time = Window.partitionBy("symbol").orderBy("w")
    near = (
        windows.select("symbol", sf.col("window_start_ts_us").alias("w"))
        .join(loaded.withColumn("hit", sf.lit(True)), ["symbol", "w"], "left")
        .withColumn("near", sf.coalesce(sf.lag("hit").over(by_time), sf.lead("hit").over(by_time)))
        .where("near")
    )
    touched = loaded.union(near.select("symbol", "w")).distinct().persist()
    refresh = touched.collect()
    symbols = sorted({r["symbol"] for r in refresh})
    days = sorted({gold.utc_date(r["w"]).isoformat() for r in refresh})
    in_silver = (
        in_silver.where(day_predicate("event_ts", days))
        .withColumn("w", window_start())
        .join(sf.broadcast(touched), ["symbol", "w"])
    )
    baselines: dict[str, list[dict]] = {}
    for r in (
        spark.table(f"{catalog}.gold.symbol_baseline")
        .where(sf.col("as_of_date").cast("string").isin(days) & sf.col("symbol").isin(symbols))
        .collect()
    ):
        baselines.setdefault(r["as_of_date"].isoformat(), []).append(r.asDict())
    features = mark_incomplete(features_df(in_silver, now_us(), baselines), windows).persist()
    merge_features(spark, catalog, features, days)
    features.unpersist()
    touched.unpersist()
    windows.unpersist()
    return len(refresh)


def minute_quality(valid):
    """Valid STREAM_FIELDS rows with event_ts → gold.stream_quality_1m rows (works on a stream or a table)."""
    from pyspark.sql import functions as sf

    lag_ms = (sf.col("kafka_ts_us") - sf.col("event_ts_us")) / 1000.0
    trade_id = sf.col("trade_id").cast("bigint")
    return (
        valid.groupBy(sf.window("event_ts", f"{WINDOW_SECONDS} seconds"), "exchange", "symbol")
        .agg(
            sf.count("*").alias("records_in"),
            # shortcut: exact distinct keeps the ids of one open minute in state; approx_count_distinct if a
            # symbol ever trades > 1e5 times a minute
            sf.size(sf.collect_set("event_id")).cast("bigint").alias("ids"),
            (sf.max(trade_id) - sf.min(trade_id) + 1).alias("id_span"),
            sf.percentile_approx(lag_ms, 0.95).alias("p95_ingest_lag_ms"),
            sf.max(lag_ms).alias("max_ingest_lag_ms"),
        )
        .select(
            sf.col("window.start").alias("window_start"),
            sf.unix_micros("window.start").alias("window_start_ts_us"),
            "exchange",
            "symbol",
            "records_in",
            (sf.col("records_in") - sf.col("ids")).alias("duplicates"),
            sf.when(sf.col("exchange") == "binance", sf.col("id_span") - sf.col("ids")).alias(
                "missing_ids"
            ),
            "p95_ingest_lag_ms",
            "max_ingest_lag_ms",
        )
    )


def progress(query) -> dict | None:
    p = query.lastProgress
    if p is None:
        return None
    dropped = (
        s["numRowsDroppedByWatermark"] for r in query.recentProgress for s in r["stateOperators"]
    )
    return {
        "query": p["name"],
        "batch_id": p["batchId"],
        "rows_in": p["numInputRows"],
        "rows_per_s": p.get("processedRowsPerSecond"),
        "watermark": p.get("eventTime", {}).get("watermark"),
        "state_rows": sum(s["numRowsTotal"] for s in p["stateOperators"]),
        # (minute, exchange, symbol) groups, not trades: Spark counts after the partial aggregation;
        # over the last 100 micro-batches it remembers
        "late_groups_dropped": sum(dropped),
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="canonical.trades.v1 → silver.trades + gold")
    parser.add_argument(
        "--available-now", action="store_true", help="drain the topic, then stop (default: run on)"
    )
    parser.add_argument(
        "--with",
        dest="extra",
        action="append",
        choices=sorted(EXTRA_QUERIES),
        default=[],
        help="also run this live flow (repeatable)",
    )
    args = parser.parse_args(argv)

    from pyspark.sql import functions as sf

    cfg = load_config()
    st, conf = cfg["storage"], cfg["stream_lakehouse"]
    catalog = cfg["iceberg"]["catalog_name"]
    spark = get_spark("cg-stream-trades", cfg)
    spark.conf.set("spark.sql.shuffle.partitions", str(conf["shuffle_partitions"]))
    spark.conf.set("spark.sql.streaming.stateStore.providerClass", ROCKSDB)

    def source(name: str = topic(TOPIC)["name"]):  # fail fast if not in the registry
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", cfg["kafka"]["bootstrap_servers"])
            .option("subscribe", name)
            .option("startingOffsets", "earliest")  # first run only; then the checkpoint decides
            .option("maxOffsetsPerTrigger", int(conf["max_offsets_per_trigger"]))
            .load()
        )

    def writer(df, name: str):
        trigger = (
            {"availableNow": True}
            if args.available_now
            else {"processingTime": f"{conf['trigger_seconds']} seconds"}
        )
        return (
            df.writeStream.queryName(name)
            .option(
                "checkpointLocation", f"s3a://{st['bucket']}/{conf['checkpoint_prefix']}/{name}"
            )
            .trigger(**trigger)
        )

    trades = writer(source(), "trades").foreachBatch(lambda df, i: load_batch(df, i, cfg)).start()
    valid = (
        parse(source(), int(conf["max_future_seconds"]))
        .where("reject_reason IS NULL")
        .withColumn("event_ts", sf.expr("timestamp_micros(event_ts_us)"))
        .withWatermark("event_ts", f"{cfg['detector']['allowed_lateness_seconds']} seconds")
    )
    quality = (
        writer(minute_quality(valid), "stream_quality")
        .option("fanout-enabled", "true")  # rows are not sorted by partition
        .toTable(f"{catalog}.gold.stream_quality_1m", format="iceberg", outputMode="append")
    )

    running = [trades, quality]
    for name in dict.fromkeys(args.extra):
        module = EXTRA_QUERIES[name]()
        running.append(
            writer(source(module.TOPIC), name)
            .foreachBatch(lambda df, i, m=module: m.load_batch(df, i, cfg))
            .start()
        )
    try:
        while running:
            for q in list(running):
                done = q.awaitTermination(
                    int(conf["trigger_seconds"])
                )  # raises if the query failed
                log_kv(
                    log, logging.INFO, "stream progress", job="stream_trades", **progress(q) or {}
                )
                if done:
                    running.remove(q)
    finally:
        spark.stop()  # one dead query must end the app, so that the operator restarts both


if __name__ == "__main__":
    main()
