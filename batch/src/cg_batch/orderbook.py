"""Binance partial book depth (raw.depth.binance.v1, R2 collector `binance_depth`, ING-13) → silver.orderbook_snapshots.

One RawEnvelope v1 per snapshot, payload as received from the combined stream:
    {"stream": "btcusdt@depth20@1000ms", "data": {"lastUpdateId": 1, "bids": [["price", "qty"], ...], "asks": [...]}}
The row keeps a summary for analysis (best prices, spread, quantity and imbalance over the top 5 / 20 levels) and the
levels themselves (bids_json / asks_json, typed as array<struct<price,qty>> in Spark) for spoofing rules (R3 DET-12).
# VERIFY (Binance spot WebSocket docs, "Partial Book Depth Streams"): the payload carries no event time, so a snapshot
# is stamped with the collector's ingest_ts_us; bids come best (highest) first and asks best (lowest) first.
"""

import json
import math
from collections.abc import Mapping

from cryptoguard_common.reference import symbol_map

EXCHANGE = "binance"
FIELDS = (
    "event_id",
    "exchange",
    "symbol",
    "native_symbol",
    "snapshot_ts_us",
    "last_update_id",
    "best_bid",
    "best_ask",
    "mid_price",
    "spread_bps",
    "bid_qty_5",
    "ask_qty_5",
    "bid_qty_20",
    "ask_qty_20",
    "imbalance_5",
    "imbalance_20",
    "bids_json",
    "asks_json",
)


def _levels(side) -> list[tuple[float, float]]:
    levels = [(float(p), float(q)) for p, q in side]
    if any(not (math.isfinite(p) and math.isfinite(q)) or p <= 0 or q < 0 for p, q in levels):
        raise ValueError("bad level")
    return levels


def _imbalance(bid_qty: float, ask_qty: float) -> float | None:
    """+1 = only bids, -1 = only asks."""
    total = bid_qty + ask_qty
    return None if total == 0 else (bid_qty - ask_qty) / total


def snapshot_record(envelope: Mapping) -> tuple[dict | None, str | None]:
    """RawEnvelope v1 → (FIELDS record, None) or (None, reject reason: SCHEMA_ERROR | UNKNOWN_SYMBOL)."""
    try:
        payload = envelope["payload"]
        data = payload.get("data", payload)
        bids, asks = _levels(data["bids"]), _levels(data["asks"])
        last_update_id = int(data["lastUpdateId"])
        native = str(envelope["native_symbol"])
        ts = int(envelope["ingest_ts_us"])
    except (KeyError, TypeError, ValueError, AttributeError):
        return None, "SCHEMA_ERROR"
    info = symbol_map().get((EXCHANGE, native))
    if info is None:
        return None, "UNKNOWN_SYMBOL"
    bid = bids[0][0] if bids else None
    ask = asks[0][0] if asks else None
    mid = (bid + ask) / 2 if bid and ask else None
    qty = {
        (side, n): sum(q for _, q in levels[:n])
        for side, levels in (("bid", bids), ("ask", asks))
        for n in (5, 20)
    }
    return {
        "event_id": f"{EXCHANGE}:{native}:{last_update_id}",
        "exchange": EXCHANGE,
        "symbol": info.symbol,
        "native_symbol": native,
        "snapshot_ts_us": ts,
        "last_update_id": last_update_id,
        "best_bid": bid,
        "best_ask": ask,
        "mid_price": mid,
        "spread_bps": (ask - bid) / mid * 1e4 if mid else None,
        "bid_qty_5": qty["bid", 5],
        "ask_qty_5": qty["ask", 5],
        "bid_qty_20": qty["bid", 20],
        "ask_qty_20": qty["ask", 20],
        "imbalance_5": _imbalance(qty["bid", 5], qty["ask", 5]),
        "imbalance_20": _imbalance(qty["bid", 20], qty["ask", 20]),
        "bids_json": json.dumps([{"price": p, "qty": q} for p, q in bids]),
        "asks_json": json.dumps([{"price": p, "qty": q} for p, q in asks]),
    }, None
