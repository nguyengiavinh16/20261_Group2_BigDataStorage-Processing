"""Kafka canonical.onchain_transfers.v1 → silver.onchain_transfers within a minute (query `onchain` of stream_trades).

Live ERC-20 transfers come from R2's eth_rpc collector + normalizer (ING-10/11) as `pending`, or `retracted` after a
reorg; the daily AWS job (BAT-07) later writes the same event_id as `confirmed` (finalized blocks). Every micro-batch:
1. parse + validate (cg_batch.stream.onchain_record): tracked tokens only, bad messages to silver.trades_quarantine,
2. amount_usd when the normalizer left it null: USD-pegged = amount, WETH × ETH price of the block minute from
   silver.minute_price, else the close of ETH-USDT in gold.symbol_features_1m (the live trades of the same job),
3. keep the last message of each event_id (by offset: the topic is keyed by token, so one event = one partition)
   and MERGE on event_id with onchain.STREAM_WHEN_MATCHED: a replayed batch changes nothing, a confirmed row is
   never downgraded.
"""

import logging
import time
from datetime import date, timedelta

from cg_batch import onchain, stream
from cg_batch.jobs.stream_trades import kafka_rows, quarantine, reject_counts
from cg_batch.spark_io import (
    day_predicate,
    merge_into,
    minute_prices,
    pandas_records,
    spark_schema,
    to_frames,
)
from cryptoguard_common.contracts import topic
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.reference import token_registry

log = get_logger("cg_batch.jobs.stream_onchain")

TOPIC = topic("canonical.onchain_transfers.v1")["name"]  # fail fast if not in the registry
PRICE_SYMBOL = ("ETH-USDT", "binance")  # gold.symbol_features_1m row whose close prices ETH


def eth_prices(spark, catalog: str, days: list[str]) -> dict[tuple[str, int], float]:
    """{("ETH", minute_ts_us): USD} for the days: silver.minute_price (klines) over the live trade closes."""
    from pyspark.sql import functions as sf

    symbol, exchange = PRICE_SYMBOL
    live = (
        spark.table(f"{catalog}.gold.symbol_features_1m")
        .where(day_predicate("window_start", days))
        .where((sf.col("symbol") == symbol) & (sf.col("exchange") == exchange))
        .select("window_start_ts_us", "close")
        .collect()
    )
    klines = {k: v for k, v in minute_prices(spark, catalog, days).items() if k[0] == "ETH"}
    return {("ETH", r["window_start_ts_us"]): r["close"] for r in live} | klines


def load_batch(messages, batch_id: int, cfg: dict) -> dict:
    from pyspark.sql import Window
    from pyspark.sql import functions as sf

    started = time.monotonic()
    spark = messages.sparkSession
    catalog = cfg["iceberg"]["catalog_name"]
    rows = kafka_rows(messages).persist()
    # blocks are seconds older than their broker time: the broker days and the day before cover them
    broker_days = {
        r[0]
        for r in rows.select(sf.expr("to_date(timestamp_micros(kafka_ts_us))")).distinct().collect()
    }
    price_days = sorted(
        {str(d - timedelta(days=n)) for d in broker_days if isinstance(d, date) for n in (0, 1)}
    )
    tokens = onchain.tracked_tokens(token_registry())
    prices = eth_prices(spark, catalog, price_days) if price_days else {}

    def fn(batches):
        for pdf in batches:
            recs = (
                stream.onchain_record(m, tokens=tokens, prices=prices) for m in pandas_records(pdf)
            )
            yield from to_frames(recs, stream.ONCHAIN_FIELDS)

    records = rows.mapInPandas(fn, spark_schema(stream.ONCHAIN_FIELDS, extra=())).persist()
    counts = reject_counts(records)
    out = {
        "rows_in": sum(counts.values()),
        "rejected": {k: v for k, v in counts.items() if k},
        "eth_minutes": len(prices),
        "changed": 0,
    }
    if out["rejected"]:
        quarantine(spark, catalog, records)
    if counts.get(None):
        last = Window.partitionBy("event_id").orderBy(sf.desc("kafka_offset"))
        src = (
            records.where("reject_reason IS NULL")
            .withColumn("n", sf.row_number().over(last))
            .where("n = 1")
            .withColumn("block_ts", sf.expr("timestamp_micros(block_ts_us)"))
            .select(*onchain.SILVER_FIELDS[:4], "block_ts", *onchain.SILVER_FIELDS[4:])
            .persist()
        )
        days = sorted(
            r[0] for r in src.select(sf.date_format("block_ts", "yyyy-MM-dd")).distinct().collect()
        )
        out["usd_missing"] = src.where("amount_usd IS NULL").count()
        out["changed"] = merge_into(
            spark,
            f"{catalog}.silver.onchain_transfers",
            src,
            "t.event_id = s.event_id AND " + day_predicate("t.block_ts", days),
            when_matched=onchain.STREAM_WHEN_MATCHED,
        )
        src.unpersist()
    records.unpersist()
    rows.unpersist()
    log_kv(
        log,
        logging.WARNING if out["rejected"] else logging.INFO,
        "micro-batch merged",
        job="stream_onchain",
        batch_id=batch_id,
        duration_s=round(time.monotonic() - started, 1),
        **out,
    )
    return out
