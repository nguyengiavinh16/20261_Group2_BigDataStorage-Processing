"""Pure query logic for the API (MLS-03, reused by MLS-05): validation, Mongo filters, cursors,
pagination and response shaping.

No FastAPI or pymongo imports here, so each rule is unit-tested without a cluster. The API layer
(`api.py`) and the Mongo layer (`repo.py`) only wire these functions together.
"""

from __future__ import annotations

import base64
import binascii
import json
import math
import re
from typing import Any

ALERT_TYPES = frozenset(
    {
        "PUMP_SUSPECTED",
        "DUMP_PHASE",
        "WASH_TRADING_SUSPECTED",
        "CROSS_VENUE_DIVERGENCE",
        "SPOOFING_SUSPECTED",
        "RISKY_FUNDING_INFLOW",
    }
)
EXCHANGES = frozenset({"binance", "okx", "coinbase", "kraken", "ALL"})
CASE_STATUSES = frozenset({"open", "closed"})
SYMBOL_RE = re.compile(r"^[A-Z0-9]{2,15}-[A-Z0-9]{2,10}$")
ADDRESS_RE = re.compile(r"^0x[0-9a-f]{40}$")

ALERT_SORT = [("detected_at_ts_us", -1), ("_id", -1)]
CASE_SORT_LATEST = [("last_alert_ts_us", -1), ("_id", -1)]
CASE_SORT_RISK = [("max_risk", -1), ("_id", -1)]
CASE_ALERTS_SORT = [("window_start_ts_us", 1), ("_id", 1)]
FEATURES_SORT = [("window_start_ts_us", 1)]

CASE_FEATURE_MARGIN_US = 30 * 60 * 1_000_000


class QueryError(ValueError):
    """Client sent an invalid parameter. The API maps it to HTTP 400."""


# ---------- validation ----------
def check_symbol(symbol: str) -> str:
    if not SYMBOL_RE.match(symbol or ""):
        raise QueryError(f"invalid symbol {symbol!r}, expected BASE-QUOTE")
    return symbol


def check_exchange(exchange: str) -> str:
    if exchange not in EXCHANGES:
        raise QueryError(f"invalid exchange {exchange!r}")
    return exchange


def check_alert_type(alert_type: str) -> str:
    if alert_type not in ALERT_TYPES:
        raise QueryError(f"invalid alert_type {alert_type!r}")
    return alert_type


def check_address(address: str) -> str:
    if not ADDRESS_RE.match(address or ""):
        raise QueryError("address must be 0x + 40 lowercase hex characters")
    return address


def check_limit(limit: int, maximum: int) -> int:
    if not 1 <= limit <= maximum:
        raise QueryError(f"limit must be between 1 and {maximum}")
    return limit


def check_range(from_ts_us: int | None, to_ts_us: int | None) -> None:
    if from_ts_us is not None and to_ts_us is not None and from_ts_us > to_ts_us:
        raise QueryError("from_ts_us must be <= to_ts_us")


# ---------- cursor pagination ----------
def encode_cursor(sort_ts_us: int, doc_id: str) -> str:
    raw = json.dumps([int(sort_ts_us), str(doc_id)], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[int, str]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        ts, doc_id = json.loads(base64.urlsafe_b64decode(padded.encode()))
    except (binascii.Error, ValueError, TypeError) as exc:
        raise QueryError("invalid cursor") from exc
    if not isinstance(ts, int) or isinstance(ts, bool) or not isinstance(doc_id, str):
        raise QueryError("invalid cursor")
    return ts, doc_id


def paginate(docs: list[dict], limit: int) -> tuple[list[dict], str | None]:
    """`docs` was fetched with limit + 1 rows, sorted like ALERT_SORT. Returns (page, next_cursor)."""
    if len(docs) <= limit:
        return docs, None
    page = docs[:limit]
    last = page[-1]
    return page, encode_cursor(last["detected_at_ts_us"], last["_id"])


# ---------- Mongo filters ----------
def _and(clauses: list[dict]) -> dict:
    if not clauses:
        return {}
    return clauses[0] if len(clauses) == 1 else {"$and": clauses}


def alert_filter(
    *,
    symbol: str | None = None,
    exchange: str | None = None,
    alert_type: str | None = None,
    min_risk: float = 0.0,
    severity: str | None = None,
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
    cursor: str | None = None,
) -> dict:
    """Filter for the `alerts` collection. Time range applies to detected_at_ts_us (feed order)."""
    check_range(from_ts_us, to_ts_us)
    clauses: list[dict] = []
    if not 0 <= min_risk <= 1:
        raise QueryError("min_risk must be between 0 and 1")
    if severity is not None:
        if severity not in {"low", "medium", "high", "critical"}:
            raise QueryError("invalid severity")
        clauses.append({"severity": severity})
    if symbol:
        clauses.append({"symbol": check_symbol(symbol)})
    if exchange:
        clauses.append({"exchange": check_exchange(exchange)})
    if alert_type:
        clauses.append({"alert_type": check_alert_type(alert_type)})
    if min_risk and min_risk > 0:
        clauses.append({"risk_score": {"$gte": float(min_risk)}})
    if from_ts_us is not None:
        clauses.append({"detected_at_ts_us": {"$gte": int(from_ts_us)}})
    if to_ts_us is not None:
        clauses.append({"detected_at_ts_us": {"$lte": int(to_ts_us)}})
    if cursor:
        ts, doc_id = decode_cursor(cursor)
        clauses.append(
            {
                "$or": [
                    {"detected_at_ts_us": {"$lt": ts}},
                    {"detected_at_ts_us": ts, "_id": {"$lt": doc_id}},
                ]
            }
        )
    return _and(clauses)


def case_filter(
    *, status: str | None = None, symbol: str | None = None, cursor: str | None = None
) -> dict:
    clauses: list[dict] = []
    if status:
        if status not in CASE_STATUSES:
            raise QueryError(f"invalid status {status!r}")
        clauses.append({"status": status})
    if symbol:
        clauses.append({"symbol": check_symbol(symbol)})
    if cursor:
        try:
            value, doc_id = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
            if (
                type(value) not in (int, float)
                or not math.isfinite(value)
                or not isinstance(doc_id, str)
            ):
                raise ValueError("invalid cursor")
        except (ValueError, TypeError, binascii.Error) as exc:
            raise QueryError("invalid case cursor") from exc
        field = case_sort(status)[0][0]
        clauses.append({"$or": [{field: {"$lt": value}}, {field: value, "_id": {"$lt": doc_id}}]})
    return _and(clauses)


def paginate_cases(
    docs: list[dict], limit: int, status: str | None
) -> tuple[list[dict], str | None]:
    page = docs[:limit]
    cursor = None
    if len(docs) > limit:
        last = page[-1]
        raw = json.dumps([last[case_sort(status)[0][0]], last["_id"]]).encode()
        cursor = base64.urlsafe_b64encode(raw).decode().rstrip("=")
    return page, cursor


def case_sort(status: str | None) -> list[tuple[str, int]]:
    """Open cases are triaged by risk; everything else by recency."""
    return CASE_SORT_RISK if status == "open" else CASE_SORT_LATEST


def features_filter(
    *,
    symbol: str,
    exchange: str = "ALL",
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
) -> dict:
    check_range(from_ts_us, to_ts_us)
    clauses: list[dict] = [{"symbol": check_symbol(symbol)}, {"exchange": check_exchange(exchange)}]
    if from_ts_us is not None:
        clauses.append({"window_start_ts_us": {"$gte": int(from_ts_us)}})
    if to_ts_us is not None:
        clauses.append({"window_start_ts_us": {"$lte": int(to_ts_us)}})
    return _and(clauses)


def case_feature_window(case: dict) -> tuple[int, int]:
    """Features to show on a case page: first alert − 30 min … last alert + 30 min."""
    return (
        int(case["first_alert_ts_us"]) - CASE_FEATURE_MARGIN_US,
        int(case["last_alert_ts_us"]) + CASE_FEATURE_MARGIN_US,
    )


# ---------- response shaping ----------
INTERNAL_FIELDS = frozenset({"_id", "alert_ids", "computed_at", "_stored_at_ts_us"})


def to_api(doc: dict, extra_drop: frozenset[str] = frozenset()) -> dict[str, Any]:
    """Contract-shaped document: drops _id and storage-only fields (see API.md §1)."""
    drop = INTERNAL_FIELDS | extra_drop
    return {k: v for k, v in doc.items() if k not in drop}


def case_payload(case: dict, alerts: list[dict], features: list[dict]) -> dict:
    """Response of GET /cases/{id} (API.md §2.1). Alerts are ordered by window start."""
    ordered = sorted(alerts, key=lambda a: (a["window_start_ts_us"], str(a["_id"])))
    return {
        "case": to_api(case),
        "alerts": [to_api(a) for a in ordered],
        "features": [to_api(f) for f in features],
    }


# ---------- live feed (WebSocket) ----------
class StreamCursor:
    """Tracks which alerts a WebSocket client has already received.

    The query is `detected_at_ts_us >= last_ts` (inclusive, so nothing is lost at the boundary);
    ids already sent at `last_ts` are skipped so nothing is sent twice.
    """

    def __init__(self, start_ts_us: int):
        self.last_ts = int(start_ts_us)
        self._seen_at_last: set[str] = set()

    def accept(self, docs_ascending: list[dict]) -> list[dict]:
        fresh: list[dict] = []
        for doc in docs_ascending:
            ts = int(doc["detected_at_ts_us"])
            if ts < self.last_ts:
                continue
            if ts == self.last_ts and doc["_id"] in self._seen_at_last:
                continue
            fresh.append(doc)
            if ts > self.last_ts:
                self.last_ts = ts
                self._seen_at_last = {doc["_id"]}
            else:
                self._seen_at_last.add(doc["_id"])
        return fresh
