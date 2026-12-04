"""Kafka message → Silver record for the streaming lakehouse job (BAT-15). Pure Python, run in mapInPandas.

Same parser as the batch path (silver.live_trade_record), plus what only a stream can check: an event from the
future would push the watermark of gold.stream_quality_1m forward and make Spark drop every honest trade after
it, so it is quarantined (FUTURE_EVENT) before any stateful operator sees it.
"""

from collections.abc import Iterable, Iterator, Mapping

from cg_batch import silver
from cryptoguard_common.timeutil import US_PER_SECOND

KAFKA_FIELDS = ("topic", "kafka_partition", "kafka_offset", "kafka_ts_us")
STREAM_FIELDS = (*silver.TRADE_FIELDS, "reject_reason", "raw_value", *KAFKA_FIELDS)
QUARANTINE_FIELDS = (*KAFKA_FIELDS, "reject_reason", "raw_value")


def stream_record(message: Mapping, *, max_future_seconds: int) -> dict:
    """One Kafka message {value, *KAFKA_FIELDS} → STREAM_FIELDS; raw_value is kept for rejects only."""
    value = message["value"] or ""  # a tombstone has no value
    rec = silver.live_trade_record(value)
    reason = rec["reject_reason"]
    if (
        reason is None
        and rec["event_ts_us"] > message["kafka_ts_us"] + max_future_seconds * US_PER_SECOND
    ):
        reason = "FUTURE_EVENT"
    return (
        {f: rec[f] for f in silver.TRADE_FIELDS}
        | {f: message[f] for f in KAFKA_FIELDS}
        | {"reject_reason": reason, "raw_value": None if reason is None else value}
    )


def stream_records(messages: Iterable[Mapping], *, max_future_seconds: int) -> Iterator[dict]:
    for message in messages:
        yield stream_record(message, max_future_seconds=max_future_seconds)
