"""Envelope-level normalization: dispatch to adapters, dedup/gap tracking, turn failures into DLQ records (ING-05/06/09/11)."""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from cryptoguard_common.contracts import is_valid
from cryptoguard_common.timeutil import now_us
from normalizer.adapters import ADAPTERS, AdapterError
from normalizer.dedup import TtlDedupSet
from normalizer.gaps import EnvelopeSeqGapTracker, TradeGapTracker
from normalizer.onchain import (
    adapt_eth_transfer,
    onchain_dedup_key,
    parse_new_head,
    promote_confirmed_transfers,
)

MAX_BLOCK_TS_CACHE = 256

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
        "Sequence gaps observed in trade_id or envelope seq",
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


def _extract_trade_steps(envelope: dict) -> dict[str, int]:
    """Extract per-tradeId aggregation `count` step for OKX trades if present."""
    steps: dict[str, int] = {}
    if envelope.get("source") != "okx":
        return steps
    payload = envelope.get("payload")
    if not isinstance(payload, dict):
        return steps
    items = payload.get("data")
    if not isinstance(items, list):
        return steps
    for item in items:
        if isinstance(item, dict) and item.get("tradeId") is not None:
            raw_cnt = item.get("count", 1)
            cnt = (
                int(raw_cnt)
                if isinstance(raw_cnt, int) or (isinstance(raw_cnt, str) and raw_cnt.isdigit())
                else 1
            )
            steps[str(item["tradeId"])] = max(1, cnt)
    return steps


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
    block_timestamps: dict[int, int] | None = None,
    required_confirmations: int = 12,
) -> tuple[list[dict], list[dict], int | None, int | None]:
    """Normalize an eth_rpc RawEnvelope -> (transfers, dlq_records, head_block_number, head_block_ts_us)."""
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
        return t, d, head_block_number, None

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
        return t, d, head_block_number, None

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
        return t, d, head_block_number, None

    if envelope.get("channel") == "new_head":
        try:
            new_head, head_ts_us = parse_new_head(payload)
            return [], [], new_head, head_ts_us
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
            return t, d, head_block_number, None

    try:
        transfer = adapt_eth_transfer(
            payload,
            envelope["ingest_ts_us"],
            head_block_number=head_block_number,
            block_timestamps=block_timestamps,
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
        return t, d, head_block_number, None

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
        return t, d, head_block_number, None

    return [transfer], [], head_block_number, None


@dataclass
class NormalizerStats:
    emitted_trades: int = 0
    emitted_transfers: int = 0
    duplicates_dropped: int = 0
    dlq_emitted: int = 0
    gaps_detected: int = 0


@dataclass
class NormalizerPipeline:
    """Stateful stream normalizer combining validation, TTL dedup, gap detection, confirmation promotion, and metrics."""

    dedup: TtlDedupSet = field(default_factory=TtlDedupSet)
    gaps: TradeGapTracker = field(default_factory=TradeGapTracker)
    seq_gaps: EnvelopeSeqGapTracker = field(default_factory=EnvelopeSeqGapTracker)
    required_confirmations: int = 12
    head_block_number: int | None = None
    block_timestamps: dict[int, int] = field(default_factory=dict)
    pending_transfers: dict[str, dict] = field(default_factory=dict)
    stats: NormalizerStats = field(default_factory=NormalizerStats)

    def _prune_block_timestamps(self) -> None:
        if self.head_block_number is None or len(self.block_timestamps) <= MAX_BLOCK_TS_CACHE:
            return
        cutoff = self.head_block_number - MAX_BLOCK_TS_CACHE
        for blk in [b for b in self.block_timestamps if b < cutoff]:
            del self.block_timestamps[blk]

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

        trade_steps: dict[str, int] = {}
        try:
            env = json.loads(raw_value)
            if isinstance(env, dict) and isinstance(env.get("source"), str) and isinstance(env.get("conn_id"), str) and isinstance(env.get("seq"), int):
                seq_gap = self.seq_gaps.observe(env["source"], env["conn_id"], env["seq"])
                if seq_gap > 0:
                    self.stats.gaps_detected += seq_gap
                    if NORM_GAPS is not None:
                        NORM_GAPS.labels(env["source"]).inc(seq_gap)
                trade_steps = _extract_trade_steps(env)
        except Exception:  # noqa: BLE001
            pass

        accepted: list[dict] = []
        for t in trades:
            if self.dedup.is_duplicate(t["event_id"], current_us=current_us):
                self.stats.duplicates_dropped += 1
                if NORM_DUPLICATES is not None:
                    NORM_DUPLICATES.labels(t["exchange"]).inc()
                continue
            step = trade_steps.get(t["trade_id"], 1)
            gap = self.gaps.observe(t["exchange"], t["native_symbol"], t["trade_id"], step=step)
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
        transfers, dlq, new_head, head_ts_us = normalize_onchain_envelope(
            raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            key=key,
            head_block_number=self.head_block_number,
            block_timestamps=self.block_timestamps,
            required_confirmations=self.required_confirmations,
        )

        promoted: list[dict] = []
        if new_head is not None:
            if head_ts_us is not None:
                self.block_timestamps[new_head] = head_ts_us
            if self.head_block_number is None or new_head > self.head_block_number:
                self.head_block_number = new_head
            self._prune_block_timestamps()
            promoted = promote_confirmed_transfers(
                self.pending_transfers,
                self.head_block_number,
                self.required_confirmations,
                self.block_timestamps,
            )

        candidates = [*transfers, *promoted]
        accepted: list[dict] = []
        for tr in candidates:
            if tr["status"] == "pending":
                self.pending_transfers[tr["event_id"]] = tr
            else:
                self.pending_transfers.pop(tr["event_id"], None)

            if self.dedup.is_duplicate(onchain_dedup_key(tr), current_us=current_us):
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
