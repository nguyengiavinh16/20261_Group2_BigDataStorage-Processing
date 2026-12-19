"""Pure order-book depth & futures derivatives normalizers (P4, owner: R2).

Adapts four sources without network/Kafka I/O:
1. Binance Spot WS partial/diff depth (``adapt_binance_depth_ws``, ``normalize_depth_envelope``).
   # VERIFY (Binance Spot WS docs): partial depth has ``lastUpdateId/bids/asks`` and no event time;
   # diff depth has ``e="depthUpdate"/E/s/U/u/b/a``.
2. Binance UM futures ``bookDepth`` daily CSV rows (``normalize_book_depth_rows``).
   # VERIFY (data.binance.vision futures/um/daily/bookDepth): expected header
   # ``timestamp,percentage,depth,notional`` where negative percentage = bid side, positive = ask side.
3. Binance UM futures ``metrics`` daily CSV rows (``normalize_futures_metrics_row``).
   # VERIFY (data.binance.vision futures/um/daily/metrics): expected header
   # ``create_time,symbol,sum_open_interest,sum_open_interest_value,
   # count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,
   # count_long_short_ratio,sum_taker_long_short_vol_ratio``.
4. Tardis ``book_snapshot_25`` daily CSV rows (``normalize_tardis_book25_row``).
   # VERIFY (docs.tardis.dev/downloadable-csv-files#book_snapshot_25): expected columns
   # ``exchange,symbol,timestamp,local_timestamp,asks[0..24].price/amount,bids[0..24].price/amount``.
"""

from __future__ import annotations

import json
import math
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence

from cryptoguard_common.contracts import is_valid
from cryptoguard_common.reference import symbol_map
from cryptoguard_common.timeutil import epoch_to_us, iso_to_us, now_us
from normalizer.adapters import AdapterError


def _dlq(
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


def _to_float(
    value: object, field_name: str, *, allow_zero: bool = True, allow_negative: bool = False
) -> float:
    if isinstance(value, bool):
        raise AdapterError("INVALID_VALUE", f"{field_name} cannot be boolean: {value!r}")
    try:
        num = float(value)
    except (TypeError, ValueError) as exc:
        raise AdapterError("INVALID_VALUE", f"{field_name} not numeric: {value!r}") from exc
    if not math.isfinite(num):
        raise AdapterError("INVALID_VALUE", f"{field_name} not finite: {value!r}")
    if not allow_negative and num < 0:
        raise AdapterError("INVALID_VALUE", f"{field_name} must be >= 0, got {num}")
    if not allow_zero and num == 0:
        raise AdapterError("INVALID_VALUE", f"{field_name} must be > 0, got {num}")
    return num


def _to_int(value: object, field_name: str) -> int:
    if isinstance(value, bool):
        raise AdapterError("INVALID_VALUE", f"{field_name} cannot be boolean: {value!r}")
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise AdapterError("INVALID_VALUE", f"{field_name} not an integer: {value!r}") from exc


def _parse_timestamp_us(raw: object, field_name: str = "timestamp") -> int:
    if raw is None or raw == "":
        raise AdapterError("SCHEMA_VIOLATION", f"missing {field_name}")
    if isinstance(raw, bool):
        raise AdapterError("INVALID_VALUE", f"{field_name} cannot be boolean")
    text = str(raw).strip()
    if not text:
        raise AdapterError("SCHEMA_VIOLATION", f"empty {field_name}")
    try:
        if text.replace(".", "", 1).isdigit():
            return epoch_to_us(text)
        return iso_to_us(text.replace(" ", "T"))
    except ValueError as exc:
        raise AdapterError("INVALID_VALUE", f"invalid {field_name}: {raw!r}") from exc


def _parse_levels(raw_levels: object, side_name: str) -> list[dict[str, float]]:
    if not isinstance(raw_levels, Sequence) or isinstance(raw_levels, (str, bytes)):
        raise AdapterError("SCHEMA_VIOLATION", f"{side_name} must be a list of [price, qty] pairs")
    levels: list[dict[str, float]] = []
    for idx, entry in enumerate(raw_levels):
        if not isinstance(entry, Sequence) or isinstance(entry, (str, bytes)) or len(entry) < 2:
            raise AdapterError("SCHEMA_VIOLATION", f"{side_name}[{idx}] must have [price, qty]")
        price = _to_float(entry[0], f"{side_name}[{idx}].price", allow_zero=False)
        qty = _to_float(entry[1], f"{side_name}[{idx}].qty", allow_zero=True)
        levels.append({"price": price, "qty": qty})
    return levels


def _imbalance(bid_val: float, ask_val: float) -> float | None:
    """Normalized order-book imbalance in [-1, +1]; None when both sides are zero."""
    total = bid_val + ask_val
    return None if total == 0 else (bid_val - ask_val) / total


def _summarize_book(
    bids: list[dict[str, float]],
    asks: list[dict[str, float]],
) -> dict[str, float | None]:
    best_bid = bids[0]["price"] if bids else None
    best_ask = asks[0]["price"] if asks else None
    mid = (best_bid + best_ask) / 2.0 if (best_bid is not None and best_ask is not None) else None
    spread_bps = ((best_ask - best_bid) / mid) * 1e4 if (mid is not None and mid > 0) else None

    bid_qty_5 = sum(lvl["qty"] for lvl in bids[:5])
    ask_qty_5 = sum(lvl["qty"] for lvl in asks[:5])
    bid_qty_20 = sum(lvl["qty"] for lvl in bids[:20])
    ask_qty_20 = sum(lvl["qty"] for lvl in asks[:20])

    bid_notional_5 = sum(lvl["price"] * lvl["qty"] for lvl in bids[:5])
    ask_notional_5 = sum(lvl["price"] * lvl["qty"] for lvl in asks[:5])
    bid_notional_20 = sum(lvl["price"] * lvl["qty"] for lvl in bids[:20])
    ask_notional_20 = sum(lvl["price"] * lvl["qty"] for lvl in asks[:20])

    return {
        "best_bid": best_bid,
        "best_ask": best_ask,
        "mid_price": mid,
        "spread_bps": spread_bps,
        "bid_qty_5": bid_qty_5,
        "ask_qty_5": ask_qty_5,
        "bid_qty_20": bid_qty_20,
        "ask_qty_20": ask_qty_20,
        "bid_notional_5": bid_notional_5,
        "ask_notional_5": ask_notional_5,
        "bid_notional_20": bid_notional_20,
        "ask_notional_20": ask_notional_20,
        "imbalance_5": _imbalance(bid_qty_5, ask_qty_5),
        "imbalance_20": _imbalance(bid_qty_20, ask_qty_20),
    }


def _resolve_binance_symbol(native_symbol: str) -> tuple[str, object]:
    native = native_symbol.strip().upper()
    info = symbol_map().get(("binance", native))
    if info is None:
        raise AdapterError("UNKNOWN_SYMBOL", f"binance native symbol {native} not in symbol_map")
    return native, info


def adapt_binance_depth_ws(
    payload: dict,
    ingest_ts_us: int,
    *,
    native_symbol: str | None = None,
    replay_run_id: str | None = None,
) -> dict:
    """Normalize one Binance WS partial or diff depth payload into a structured snapshot dict."""
    if not isinstance(payload, dict):
        raise AdapterError(
            "SCHEMA_VIOLATION", f"depth payload must be object, got {type(payload).__name__}"
        )
    data = payload.get("data", payload)
    if not isinstance(data, dict):
        raise AdapterError("SCHEMA_VIOLATION", "depth data field must be an object")

    stream = str(payload.get("stream") or "")
    stream_sym = stream.split("@", 1)[0].upper() if "@" in stream else None
    raw_native = data.get("s") or native_symbol or stream_sym
    if not raw_native:
        raise AdapterError("SCHEMA_VIOLATION", "depth message missing native symbol")
    native, info = _resolve_binance_symbol(str(raw_native))

    if data.get("e") == "depthUpdate":
        depth_mode = "diff"
        if "u" not in data:
            raise AdapterError("SCHEMA_VIOLATION", "binance depthUpdate missing 'u'")
        update_id = _to_int(data["u"], "u")
        event_ts_us = epoch_to_us(data["E"]) if data.get("E") is not None else int(ingest_ts_us)
        bids = _parse_levels(data.get("b", []), "b")
        asks = _parse_levels(data.get("a", []), "a")
    elif "lastUpdateId" in data and "bids" in data and "asks" in data:
        depth_mode = "snapshot"
        update_id = _to_int(data["lastUpdateId"], "lastUpdateId")
        event_ts_us = int(ingest_ts_us)
        bids = _parse_levels(data["bids"], "bids")
        asks = _parse_levels(data["asks"], "asks")
    else:
        raise AdapterError(
            "SCHEMA_VIOLATION",
            "expected Binance partial depth (lastUpdateId/bids/asks) or diff depth (depthUpdate)",
        )

    summary = _summarize_book(bids, asks)
    return {
        "schema_version": "1.0",
        "event_id": f"binance:{native}:{update_id}",
        "exchange": "binance",
        "symbol": info.symbol,
        "base": info.base,
        "quote": info.quote,
        "native_symbol": native,
        "depth_mode": depth_mode,
        "update_id": update_id,
        "event_ts_us": int(event_ts_us),
        "ingest_ts_us": int(ingest_ts_us),
        **summary,
        "bids": bids,
        "asks": asks,
        "replay_run_id": replay_run_id,
    }


def normalize_depth_envelope(
    raw_value: str,
    *,
    source_topic: str,
    partition: int | None = None,
    offset: int | None = None,
    key: str | None = None,
) -> tuple[list[dict], list[dict]]:
    """Normalize a ``raw.depth.binance.v1`` RawEnvelope JSON string into ``(snapshots, dlq_records)``."""
    try:
        envelope = json.loads(raw_value)
    except json.JSONDecodeError as exc:
        return [], [
            _dlq(
                "PARSE_ERROR",
                f"envelope is not JSON: {exc}",
                raw_value,
                source_topic=source_topic,
                detected_by="normalizer.depth_envelope",
                partition=partition,
                offset=offset,
                key=key,
            )
        ]

    if not is_valid(envelope, "raw_envelope.v1"):
        return [], [
            _dlq(
                "SCHEMA_VIOLATION",
                "envelope does not match raw_envelope.v1",
                raw_value,
                source_topic=source_topic,
                detected_by="normalizer.depth_envelope",
                partition=partition,
                offset=offset,
                key=key,
            )
        ]

    source = envelope["source"]
    channel = envelope["channel"]
    payload = envelope["payload"]
    if isinstance(payload, str):
        return [], [
            _dlq(
                "PARSE_ERROR",
                "payload is not valid JSON",
                raw_value,
                source_topic=source_topic,
                detected_by="normalizer.depth_adapter",
                partition=partition,
                offset=offset,
                key=key,
            )
        ]
    if source != "binance" or channel != "depth":
        return [], [
            _dlq(
                "SCHEMA_VIOLATION",
                f"expected source='binance' and channel='depth', got {source!r}/{channel!r}",
                raw_value,
                source_topic=source_topic,
                detected_by="normalizer.depth_adapter",
                partition=partition,
                offset=offset,
                key=key,
            )
        ]

    try:
        snap = adapt_binance_depth_ws(
            payload,
            envelope["ingest_ts_us"],
            native_symbol=envelope.get("native_symbol"),
            replay_run_id=envelope.get("replay_run_id"),
        )
    except AdapterError as exc:
        return [], [
            _dlq(
                exc.error_type,
                str(exc),
                raw_value,
                source_topic=source_topic,
                detected_by="normalizer.depth_adapter",
                partition=partition,
                offset=offset,
                key=key,
            )
        ]
    return [snap], []


def normalize_book_depth_rows(
    rows: Iterable[Mapping[str, str]],
    native_symbol: str,
    *,
    ingest_ts_us: int | None = None,
    replay_run_id: str | None = None,
) -> tuple[list[dict], list[dict]]:
    """Group Binance futures ``bookDepth`` CSV rows by timestamp into normalized snapshots + DLQs."""
    ingest_us = now_us() if ingest_ts_us is None else int(ingest_ts_us)
    source_topic = "bronze.futures.book_depth"
    try:
        native, info = _resolve_binance_symbol(native_symbol)
    except AdapterError as exc:
        return [], [
            _dlq(
                exc.error_type,
                str(exc),
                json.dumps({"native_symbol": native_symbol}),
                source_topic=source_topic,
                detected_by="normalizer.book_depth",
            )
        ]

    grouped: dict[int, list[dict[str, float]]] = defaultdict(list)
    dlqs: list[dict] = []

    for row_idx, row in enumerate(rows, start=1):
        try:
            event_ts_us = _parse_timestamp_us(row.get("timestamp"), "timestamp")
            pct = _to_float(row.get("percentage"), "percentage", allow_negative=True)
            depth = _to_float(row.get("depth"), "depth", allow_zero=True)
            notional = _to_float(row.get("notional"), "notional", allow_zero=True)
        except AdapterError as exc:
            dlqs.append(
                _dlq(
                    exc.error_type,
                    f"row[{row_idx}]: {exc}",
                    json.dumps(dict(row), ensure_ascii=False),
                    source_topic=source_topic,
                    detected_by="normalizer.book_depth",
                    key=native,
                )
            )
            continue
        grouped[event_ts_us].append({"percentage": pct, "depth": depth, "notional": notional})

    snapshots: list[dict] = []
    for event_ts_us in sorted(grouped):
        bands = sorted(grouped[event_ts_us], key=lambda b: b["percentage"])
        bid_depth_1pct = sum(b["depth"] for b in bands if -1.0 <= b["percentage"] < 0)
        ask_depth_1pct = sum(b["depth"] for b in bands if 0 < b["percentage"] <= 1.0)
        bid_depth_5pct = sum(b["depth"] for b in bands if -5.0 <= b["percentage"] < 0)
        ask_depth_5pct = sum(b["depth"] for b in bands if 0 < b["percentage"] <= 5.0)
        bid_notional_1pct = sum(b["notional"] for b in bands if -1.0 <= b["percentage"] < 0)
        ask_notional_1pct = sum(b["notional"] for b in bands if 0 < b["percentage"] <= 1.0)
        bid_notional_5pct = sum(b["notional"] for b in bands if -5.0 <= b["percentage"] < 0)
        ask_notional_5pct = sum(b["notional"] for b in bands if 0 < b["percentage"] <= 5.0)

        snapshots.append(
            {
                "schema_version": "1.0",
                "event_id": f"binance_futures:{native}:{event_ts_us}",
                "exchange": "binance_futures",
                "symbol": info.symbol,
                "base": info.base,
                "quote": info.quote,
                "native_symbol": native,
                "event_ts_us": event_ts_us,
                "ingest_ts_us": ingest_us,
                "bid_depth_1pct": bid_depth_1pct,
                "ask_depth_1pct": ask_depth_1pct,
                "bid_depth_5pct": bid_depth_5pct,
                "ask_depth_5pct": ask_depth_5pct,
                "bid_notional_1pct": bid_notional_1pct,
                "ask_notional_1pct": ask_notional_1pct,
                "bid_notional_5pct": bid_notional_5pct,
                "ask_notional_5pct": ask_notional_5pct,
                "imbalance_1pct": _imbalance(bid_depth_1pct, ask_depth_1pct),
                "imbalance_5pct": _imbalance(bid_depth_5pct, ask_depth_5pct),
                "bands": bands,
                "replay_run_id": replay_run_id,
            }
        )
    return snapshots, dlqs


def normalize_futures_metrics_row(
    row: Mapping[str, str],
    *,
    native_symbol: str | None = None,
    ingest_ts_us: int | None = None,
    replay_run_id: str | None = None,
) -> dict:
    """Normalize one Binance UM futures 5-minute ``metrics`` CSV row."""
    raw_sym = row.get("symbol") or native_symbol
    if not raw_sym:
        raise AdapterError("SCHEMA_VIOLATION", "futures metrics row missing symbol")
    native, info = _resolve_binance_symbol(str(raw_sym))
    event_ts_us = _parse_timestamp_us(row.get("create_time"), "create_time")
    ingest_us = now_us() if ingest_ts_us is None else int(ingest_ts_us)

    def _opt_float(col: str) -> float | None:
        val = row.get(col)
        if val is None or str(val).strip() == "":
            return None
        return _to_float(val, col, allow_zero=True)

    open_interest = _to_float(row.get("sum_open_interest"), "sum_open_interest", allow_zero=True)
    open_interest_value = _to_float(
        row.get("sum_open_interest_value"), "sum_open_interest_value", allow_zero=True
    )

    return {
        "schema_version": "1.0",
        "event_id": f"binance_futures_metrics:{native}:{event_ts_us}",
        "exchange": "binance_futures",
        "symbol": info.symbol,
        "base": info.base,
        "quote": info.quote,
        "native_symbol": native,
        "event_ts_us": event_ts_us,
        "ingest_ts_us": ingest_us,
        "sum_open_interest": open_interest,
        "sum_open_interest_value": open_interest_value,
        "count_toptrader_long_short_ratio": _opt_float("count_toptrader_long_short_ratio"),
        "sum_toptrader_long_short_ratio": _opt_float("sum_toptrader_long_short_ratio"),
        "count_long_short_ratio": _opt_float("count_long_short_ratio"),
        "sum_taker_long_short_vol_ratio": _opt_float("sum_taker_long_short_vol_ratio"),
        "replay_run_id": replay_run_id,
    }


def normalize_tardis_book25_row(
    row: Mapping[str, str],
    *,
    exchange: str = "binance",
    ingest_ts_us: int | None = None,
    replay_run_id: str | None = None,
) -> dict:
    """Normalize one Tardis ``book_snapshot_25`` CSV row into the standard depth snapshot dict."""
    raw_sym = row.get("symbol")
    if not raw_sym:
        raise AdapterError("SCHEMA_VIOLATION", "tardis book_snapshot_25 row missing symbol")
    norm_ex = (row.get("exchange") or exchange).strip().lower()
    lookup_ex = (
        "binance" if norm_ex in ("binance", "binance-futures", "binance-delivery") else norm_ex
    )
    native = str(raw_sym).strip().upper()
    info = symbol_map().get((lookup_ex, native))
    if info is None:
        raise AdapterError(
            "UNKNOWN_SYMBOL", f"{lookup_ex} native symbol {native} not in symbol_map"
        )

    event_ts_us = _parse_timestamp_us(row.get("timestamp"), "timestamp")
    ingest_us = now_us() if ingest_ts_us is None else int(ingest_ts_us)

    bids: list[dict[str, float]] = []
    asks: list[dict[str, float]] = []
    for idx in range(25):
        bp = row.get(f"bids[{idx}].price")
        ba = row.get(f"bids[{idx}].amount")
        if bp not in (None, "") and ba not in (None, ""):
            bids.append(
                {
                    "price": _to_float(bp, f"bids[{idx}].price", allow_zero=False),
                    "qty": _to_float(ba, f"bids[{idx}].amount", allow_zero=True),
                }
            )
        ap = row.get(f"asks[{idx}].price")
        aa = row.get(f"asks[{idx}].amount")
        if ap not in (None, "") and aa not in (None, ""):
            asks.append(
                {
                    "price": _to_float(ap, f"asks[{idx}].price", allow_zero=False),
                    "qty": _to_float(aa, f"asks[{idx}].amount", allow_zero=True),
                }
            )

    summary = _summarize_book(bids, asks)
    return {
        "schema_version": "1.0",
        "event_id": f"{norm_ex}:{native}:{event_ts_us}",
        "exchange": norm_ex,
        "symbol": info.symbol,
        "base": info.base,
        "quote": info.quote,
        "native_symbol": native,
        "depth_mode": "snapshot",
        "update_id": event_ts_us,
        "event_ts_us": event_ts_us,
        "ingest_ts_us": ingest_us,
        **summary,
        "bids": bids,
        "asks": asks,
        "replay_run_id": replay_run_id,
    }
