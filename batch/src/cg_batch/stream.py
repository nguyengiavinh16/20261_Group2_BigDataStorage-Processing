"""Kafka message → Silver record for the streaming lakehouse job (BAT-15). Pure Python, run in mapInPandas.

Three topics: canonical.trades.v1 (stream_record), canonical.onchain_transfers.v1 (onchain_record) and
raw.depth.binance.v1 (orderbook_record). A message that cannot become a Silver row keeps its raw value and a
reject_reason, and goes to silver.trades_quarantine with its topic.

Same parser as the batch path (silver.live_trade_record), plus what only a stream can check: an event from the
future would push the watermark of gold.stream_quality_1m forward and make Spark drop every honest trade after
it, so it is quarantined (FUTURE_EVENT) before any stateful operator sees it.
"""

import json
from collections.abc import Iterable, Iterator, Mapping

from cg_batch import onchain, orderbook, silver
from cryptoguard_common.contracts import is_valid
from cryptoguard_common.reference import TokenInfo
from cryptoguard_common.timeutil import US_PER_SECOND

KAFKA_FIELDS = ("topic", "kafka_partition", "kafka_offset", "kafka_ts_us")
STREAM_FIELDS = (*silver.TRADE_FIELDS, "reject_reason", "raw_value", *KAFKA_FIELDS)
QUARANTINE_FIELDS = (*KAFKA_FIELDS, "reject_reason", "raw_value")
ONCHAIN_FIELDS = (*onchain.SILVER_FIELDS, "reject_reason", "raw_value", *KAFKA_FIELDS)
ORDERBOOK_FIELDS = (*orderbook.FIELDS, "reject_reason", "raw_value", *KAFKA_FIELDS)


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


def _row(
    rec: Mapping | None, fields: tuple[str, ...], message: Mapping, reason: str | None
) -> dict:
    rec = rec or {}
    return {f: rec.get(f) for f in fields} | {
        **{f: message[f] for f in KAFKA_FIELDS},
        "reject_reason": reason,
        "raw_value": None if reason is None else message["value"] or "",
    }


def _json(value: str | None):
    """Parsed object, or None when it is not a JSON object (NaN/Infinity count as not JSON)."""
    try:
        obj = json.loads(value or "", parse_constant=silver._no_constant)
    except ValueError:
        return None
    return obj if isinstance(obj, dict) else None


def onchain_record(
    message: Mapping, *, tokens: Mapping[str, TokenInfo], prices: onchain.Prices
) -> dict:
    """One canonical.onchain_transfers.v1 message (R2's normalizer) → ONCHAIN_FIELDS.

    Tracked tokens only, as in the AWS path; amount and amount_usd are filled when the normalizer left them null.
    """
    msg = _json(message["value"])
    if msg is None:
        return _row(None, ONCHAIN_FIELDS, message, "PARSE_ERROR")
    if not is_valid(msg, "onchain_transfer.v1"):
        return _row(None, ONCHAIN_FIELDS, message, "SCHEMA_ERROR")
    info = tokens.get(msg["token_address"].lower())
    if info is None:
        return _row(None, ONCHAIN_FIELDS, message, "UNTRACKED_TOKEN")
    amount = msg.get("amount")
    if amount is None:
        amount = int(msg["amount_raw"]) / 10**info.decimals
    usd = msg.get("amount_usd")
    if usd is None:
        usd = onchain.usd_value(info, amount, msg["block_ts_us"], prices)
    rec = msg | {
        "token_address": info.token_address,
        "token_symbol": info.token_symbol,
        "amount": amount,
        "amount_usd": usd,
    }
    return _row(rec, ONCHAIN_FIELDS, message, None)


def orderbook_record(message: Mapping) -> dict:
    """One raw.depth.binance.v1 message (RawEnvelope v1) → ORDERBOOK_FIELDS."""
    envelope = _json(message["value"])
    if envelope is None:
        return _row(None, ORDERBOOK_FIELDS, message, "PARSE_ERROR")
    if not is_valid(envelope, "raw_envelope.v1"):
        return _row(None, ORDERBOOK_FIELDS, message, "SCHEMA_ERROR")
    rec, reason = orderbook.snapshot_record(envelope)
    return _row(rec, ORDERBOOK_FIELDS, message, reason)
