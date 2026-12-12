"""Envelope-level normalization: dispatch to adapters, dedup/gap tracking, turn failures into DLQ records (ING-05/06/09/11)."""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from cryptoguard_common.contracts import is_valid
from cryptoguard_common.timeutil import now_us
from normalizer.adapters import ADAPTERS, AdapterError
from normalizer.dedup import TtlDedupSet
from normalizer.gaps import TradeGapTracker
from normalizer.onchain import adapt_eth_transfer

try:
    from prometheus_client import Counter, Histogram

    NORM_RECORDS = Counter(
        "cg_normalizer_records_total",
        "Canonical records emitted",
        ["exchange"],
    )
    NORM_DLQ = Counter(
        "cg_normalizer_dlq_total",
        "Records sent to DLQ",
        ["error_type"],
    )
    NORM_DUPLICATES = Counter(
        "cg_normalizer_duplicates_total",
        "Duplicate records dropped",
        ["exchange"],
    )
    NORM_GAPS = Counter(
        "cg_normalizer_gaps_total",
        "Sequence gaps observed in trade_id",
        ["exchange"],
    )
    NORM_INGEST_LAG_MS = Histogram(
        "cg_normalizer_ingest_lag_ms",
        "Ingest lag (ingest_ts_us - event_ts_us) in milliseconds",
        buckets=(10, 50, 100, 250, 500, 1000, 2500, 5000, 15000),
    )
except ImportError:  # pragma: no cover
    NORM_RECORDS = None
    NORM_DLQ = None
    NORM_DUPLICATES = None
    NORM_GAPS = None
    NORM_INGEST_LAG_MS = None


def dlq_record(
    error_type: str,
    message: str,
    raw_value: str,
    *,
    source_topic: str,
    detected_by: str,
    partition: int | None = None,
    offset: int | None = None,
    key: str | None = None,
) -> dict:
    return {
        "schema_version": "1.0",
        "error_type": error_type,
        "error_message": message[:2000],
        "source_topic": source_topic,
        "source_partition": partition,
        "source_offset": offset,
        "source_key": key,
        "raw_value": raw_value[:65536],
        "detected_at_ts_us": now_us(),
        "detected_by": detected_by,
    }


def _fail(
    error_type: str,
    msg: str,
    step: str,
    raw_value: str,
    *,
    source_topic: str,
    partition: int | None = None,
    offset: int | None = None,
    key: str | None = None,
) -> tuple[list[dict], list[dict]]:
    return [], [
        dlq_record(
            error_type,
            msg,
            raw_value,
            source_topic=source_topic,
            detected_by=f"normalizer.{step}",
            partition=partition,
            offset=offset,
            key=key,
        )
    ]


def normalize_envelope(
    raw_value: str,
    *,
    source_topic: str,
    partition: int | None = None,
    offset: int | None = None,
    key: str | None = None,
) -> tuple[list[dict], list[dict]]:
    """Return (canonical_trades, dlq_records) for one raw Kafka message value."""
    try:
        envelope = json.loads(raw_value)
    except json.JSONDecodeError as exc:
        return _fail(
            "PARSE_ERROR",
            f"envelope is not JSON: {exc}",
            "envelope",
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )
    if not is_valid(envelope, "raw_envelope.v1"):
        return _fail(
            "SCHEMA_VIOLATION",
            "envelope does not match raw_envelope.v1",
            "envelope",
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )

    source, payload = envelope["source"], envelope["payload"]
    if isinstance(payload, str):
        return _fail(
            "PARSE_ERROR",
            "payload is not valid JSON",
            f"{source}_adapter",
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )
    adapter = ADAPTERS.get(source)
    if adapter is None:
        return _fail(
            "OTHER",
            f"no trade adapter for source {source}",
            "dispatch",
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )

    try:
        trades = adapter(payload, envelope["ingest_ts_us"], envelope.get("replay_run_id"))
    except AdapterError as exc:
        return _fail(
            exc.error_type,
            str(exc),
            f"{source}_adapter",
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )
    except (KeyError, TypeError, ValueError) as exc:
        return _fail(
            "SCHEMA_VIOLATION",
            f"{type(exc).__name__}: {exc}",
            f"{source}_adapter",
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )

    good, bad = [], []
    for trade in trades:
        if is_valid(trade, "canonical_trade.v1"):
            good.append(trade)
        else:
            bad.extend(
                _fail(
                    "SCHEMA_VIOLATION",
                    f"canonical output invalid: {trade.get('event_id')}",
                    f"{source}_adapter",
                    raw_value,
                    source_topic=source_topic,
                    partition=partition,
                    offset=offset,
                    key=key,
                )[1]
            )
    return good, bad


def normalize_onchain_envelope(
    raw_value: str,
    *,
    source_topic: str,
    partition: int | None = None,
    offset: int | None = None,
    key: str | None = None,
    head_block_number: int | None = None,
    required_confirmations: int = 12,
) -> tuple[list[dict], list[dict], int | None]:
    """Normalize an eth_rpc RawEnvelope -> (onchain_transfers, dlq_records, updated_head_block)."""
    try:
        envelope = json.loads(raw_value)
    except json.JSONDecodeError as exc:
        t, d = _fail(
            "PARSE_ERROR",
            f"envelope is not JSON: {exc}",
            "envelope",
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )
        return t, d, head_block_number

    if not is_valid(envelope, "raw_envelope.v1"):
        t, d = _fail(
            "SCHEMA_VIOLATION",
            "envelope does not match raw_envelope.v1",
            "envelope",
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )
        return t, d, head_block_number

    payload = envelope["payload"]
    if isinstance(payload, str):
        t, d = _fail(
            "PARSE_ERROR",
            "payload is not valid JSON",
            "eth_adapter",
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )
        return t, d, head_block_number

    if envelope.get("channel") == "new_head":
        head_obj = payload
        if isinstance(head_obj.get("params"), dict) and isinstance(head_obj["params"].get("result"), dict):
            head_obj = head_obj["params"]["result"]
        raw_num = head_obj.get("number")
        try:
            new_head = int(raw_num, 16) if isinstance(raw_num, str) and raw_num.startswith("0x") else int(raw_num)
            return [], [], new_head
        except (TypeError, ValueError):
            return [], [], head_block_number

    try:
        transfer = adapt_eth_transfer(
            payload,
            envelope["ingest_ts_us"],
            head_block_number=head_block_number,
            required_confirmations=required_confirmations,
        )
    except AdapterError as exc:
        t, d = _fail(
            exc.error_type,
            str(exc),
            "eth_adapter",
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )
        return t, d, head_block_number

    if not is_valid(transfer, "onchain_transfer.v1"):
        t, d = _fail(
            "SCHEMA_VIOLATION",
            f"onchain output invalid: {transfer.get('event_id')}",
            "eth_adapter",
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )
        return t, d, head_block_number

    return [transfer], [], head_block_number


@dataclass
class NormalizerStats:
    emitted_trades: int = 0
    emitted_transfers: int = 0
    duplicates_dropped: int = 0
    dlq_emitted: int = 0
    gaps_detected: int = 0


@dataclass
class NormalizerPipeline:
    """Stateful stream normalizer combining validation, TTL dedup, gap detection, and metrics."""

    dedup: TtlDedupSet = field(default_factory=TtlDedupSet)
    gaps: TradeGapTracker = field(default_factory=TradeGapTracker)
    required_confirmations: int = 12
    head_block_number: int | None = None
    stats: NormalizerStats = field(default_factory=NormalizerStats)

    def process_trade_raw(
        self,
        raw_value: str,
        *,
        source_topic: str = "raw.trades.unknown.v1",
        partition: int | None = None,
        offset: int | None = None,
        key: str | None = None,
        current_us: int | None = None,
    ) -> tuple[list[dict], list[dict]]:
        trades, dlq = normalize_envelope(
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
        )
        accepted: list[dict] = []
        for t in trades:
            if self.dedup.is_duplicate(t["event_id"], current_us=current_us):
                self.stats.duplicates_dropped += 1
                if NORM_DUPLICATES is not None:
                    NORM_DUPLICATES.labels(t["exchange"]).inc()
                continue
            gap = self.gaps.observe(t["exchange"], t["native_symbol"], t["trade_id"])
            if gap > 0:
                self.stats.gaps_detected += gap
                if NORM_GAPS is not None:
                    NORM_GAPS.labels(t["exchange"]).inc(gap)
            self.stats.emitted_trades += 1
            if NORM_RECORDS is not None:
                NORM_RECORDS.labels(t["exchange"]).inc()
            if NORM_INGEST_LAG_MS is not None:
                lag_ms = max(0.0, (t["ingest_ts_us"] - t["event_ts_us"]) / 1000.0)
                NORM_INGEST_LAG_MS.observe(lag_ms)
            accepted.append(t)

        for d in dlq:
            self.stats.dlq_emitted += 1
            if NORM_DLQ is not None:
                NORM_DLQ.labels(d["error_type"]).inc()
        return accepted, dlq

    def process_onchain_raw(
        self,
        raw_value: str,
        *,
        source_topic: str = "raw.eth.transfers.v1",
        partition: int | None = None,
        offset: int | None = None,
        key: str | None = None,
        current_us: int | None = None,
    ) -> tuple[list[dict], list[dict]]:
        transfers, dlq, new_head = normalize_onchain_envelope(
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
            head_block_number=self.head_block_number,
            required_confirmations=self.required_confirmations,
        )
        self.head_block_number = new_head
        accepted: list[dict] = []
        for tr in transfers:
            dedup_key = (
                f"{tr['event_id']}:retract" if tr["status"] == "retracted" else tr["event_id"]
            )
            if self.dedup.is_duplicate(dedup_key, current_us=current_us):
                self.stats.duplicates_dropped += 1
                if NORM_DUPLICATES is not None:
                    NORM_DUPLICATES.labels("eth_rpc").inc()
                continue
            self.stats.emitted_transfers += 1
            if NORM_RECORDS is not None:
                NORM_RECORDS.labels("eth_rpc").inc()
            accepted.append(tr)

        for d in dlq:
            self.stats.dlq_emitted += 1
            if NORM_DLQ is not None:
                NORM_DLQ.labels(d["error_type"]).inc()
        return accepted, dlq
