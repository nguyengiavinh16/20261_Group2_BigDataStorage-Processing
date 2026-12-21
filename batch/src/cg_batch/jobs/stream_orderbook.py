"""Kafka raw.depth.binance.v1 → silver.orderbook_snapshots within a minute (query `orderbook` of stream_trades).

R2's `binance_depth` collector (ING-13) publishes one RawEnvelope per top-20 snapshot and no normalizer touches
it, so this job parses the raw envelope itself (cg_batch.orderbook) and MERGEs on event_id
(binance:<symbol>:<lastUpdateId>): an unchanged book or a replayed batch adds nothing.
"""

import logging
import time

from cg_batch import orderbook, stream
from cg_batch.jobs.stream_trades import kafka_rows, quarantine, reject_counts
from cg_batch.spark_io import day_predicate, merge_into, pandas_records, spark_schema, to_frames
from cryptoguard_common.log import get_logger, log_kv

log = get_logger("cg_batch.jobs.stream_orderbook")

# shortcut: registered in contracts/kafka-topics.yaml on R2's branch (vinh_final), not yet on main; look it up
# with cryptoguard_common.contracts.topic() once that is merged
TOPIC = "raw.depth.binance.v1"
LEVELS = "array<struct<price:double,qty:double>>"


def load_batch(messages, batch_id: int, cfg: dict) -> dict:
    from pyspark.sql import functions as sf

    started = time.monotonic()
    spark = messages.sparkSession
    catalog = cfg["iceberg"]["catalog_name"]

    def fn(batches):
        for pdf in batches:
            recs = (stream.orderbook_record(m) for m in pandas_records(pdf))
            yield from to_frames(recs, stream.ORDERBOOK_FIELDS)

    records = (
        kafka_rows(messages)
        .mapInPandas(fn, spark_schema(stream.ORDERBOOK_FIELDS, extra=()))
        .persist()
    )
    counts = reject_counts(records)
    out = {
        "rows_in": sum(counts.values()),
        "rejected": {k: v for k, v in counts.items() if k},
        "inserted": 0,
    }
    if out["rejected"]:
        quarantine(spark, catalog, records)
    if counts.get(None):
        fields = [f for f in orderbook.FIELDS if f not in ("bids_json", "asks_json")]
        src = (
            records.where("reject_reason IS NULL")
            .dropDuplicates(["event_id"])
            .select(
                *fields,
                sf.expr("timestamp_micros(snapshot_ts_us)").alias("snapshot_ts"),
                sf.from_json("bids_json", LEVELS).alias("bids"),
                sf.from_json("asks_json", LEVELS).alias("asks"),
            )
            .persist()
        )
        days = sorted(
            r[0]
            for r in src.select(sf.date_format("snapshot_ts", "yyyy-MM-dd")).distinct().collect()
        )
        out["inserted"] = merge_into(
            spark,
            f"{catalog}.silver.orderbook_snapshots",
            src,
            "t.event_id = s.event_id AND " + day_predicate("t.snapshot_ts", days),
        )
        src.unpersist()
    records.unpersist()
    log_kv(
        log,
        logging.WARNING if out["rejected"] else logging.INFO,
        "micro-batch merged",
        job="stream_orderbook",
        batch_id=batch_id,
        duration_s=round(time.monotonic() - started, 1),
        **out,
    )
    return out
