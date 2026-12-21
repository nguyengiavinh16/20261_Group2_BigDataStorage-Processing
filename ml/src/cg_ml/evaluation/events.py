"""Ground-truth pump events: load, validate, and pick control days (MLS-01, used by MLS-06).

Pure Python (stdlib + cryptoguard_common.reference). The CSV is curated in BAT-01 (R4 + R3 + R5);
every rejected row is returned with a reason so the protocol report can state how many events were
dropped and why.

Inclusion rules (ml/README.md §1.1):
  1. has_trade_data == true (verified on data.binance.vision by BAT-01)
  2. quote is a USD stablecoin (USD_QUOTES). Otherwise quote_qty_usd is null, volume_usd is null,
     volume_z is null and no pump rule can fire, so the event is undetectable by design.
     Exception for TRAINING only: Gold (R4) converts BTC/ETH-quoted volume to USD with minute prices,
     so a caller that has the Gold features passes `usd_symbols` (symbols whose rows carry volume_usd)
     and those symbols are accepted. Standard replay stays strict. The separate BTC experiment
     verifies R2/R3 evidence for each event before calling select_events.
  3. no duplicate event_id
  4. no other included event on the same symbol within 60 minutes (overlapping events)
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

from cg_ml.evaluation.metrics import PumpEvent
from cryptoguard_common.reference import USD_QUOTES

OVERLAP_US = 60 * 60 * 1_000_000
REQUIRED_COLUMNS = ("event_id", "symbol", "exchange", "quote", "start_ts_us", "has_trade_data")


@dataclass(frozen=True)
class Rejected:
    event_id: str
    reason: str


@dataclass(frozen=True)
class EventSet:
    events: list[PumpEvent]
    rejected: list[Rejected]


def _is_true(value: str) -> bool:
    return str(value).strip().lower() in ("true", "1", "yes")


def select_events(rows: list[dict], usd_symbols: frozenset[str] | None = None) -> EventSet:
    """Apply the inclusion rules to CSV rows (dicts keyed by header). Deterministic order.

    `usd_symbols`: symbols known to have USD volume in the features (see rule 2); None = strict.
    """
    rejected: list[Rejected] = []
    seen_ids: set[str] = set()
    candidates: list[PumpEvent] = []
    for row in sorted(rows, key=lambda r: (int(r["start_ts_us"]), r["event_id"])):
        eid = row["event_id"].strip()
        if eid in seen_ids:
            rejected.append(Rejected(eid, "duplicate_event_id"))
            continue
        seen_ids.add(eid)
        if not _is_true(row["has_trade_data"]):
            rejected.append(Rejected(eid, "no_trade_data_on_binance_vision"))
            continue
        has_usd_volume = usd_symbols is not None and row["symbol"].strip().upper() in usd_symbols
        if row["quote"].strip().upper() not in USD_QUOTES and not has_usd_volume:
            rejected.append(Rejected(eid, f"quote_not_usd:{row['quote'].strip().upper()}"))
            continue
        candidates.append(
            PumpEvent(
                event_id=eid,
                symbol=row["symbol"].strip().upper(),
                exchange=row["exchange"].strip().lower(),
                start_ts_us=int(row["start_ts_us"]),
            )
        )

    kept: list[PumpEvent] = []
    last_start_by_symbol: dict[str, int] = {}
    for ev in candidates:  # already sorted by start time
        prev = last_start_by_symbol.get(ev.symbol)
        if prev is not None and ev.start_ts_us - prev < OVERLAP_US:
            rejected.append(Rejected(ev.event_id, "overlaps_previous_event_same_symbol"))
            continue
        last_start_by_symbol[ev.symbol] = ev.start_ts_us
        kept.append(ev)
    return EventSet(kept, rejected)


def read_event_rows(path: str | Path) -> list[dict]:
    path = Path(path)
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        missing = [c for c in REQUIRED_COLUMNS if c not in (reader.fieldnames or [])]
        if missing:
            raise ValueError(f"{path}: missing columns {missing}")
        return [r for r in reader if any((v or "").strip() for v in r.values())]


def load_events(path: str | Path) -> EventSet:
    return select_events(read_event_rows(path))


def pick_control_days(
    candidate_days: list[date],
    event_days: list[date],
    n: int,
    *,
    margin_days: int = 2,
) -> list[date]:
    """Choose n normal (control) days, evenly spread over the eligible candidates.

    A candidate is eligible only if it is at least `margin_days` away from every event day of the
    same symbol (the caller passes one symbol's list). Deterministic: no randomness, so the same
    inputs always give the same control days and the report can be reproduced.
    """
    excluded: set[date] = set()
    for d in event_days:
        for k in range(-margin_days, margin_days + 1):
            excluded.add(d + timedelta(days=k))
    eligible = sorted(set(candidate_days) - excluded)
    if n <= 0:
        return []
    if len(eligible) < n:
        raise ValueError(f"only {len(eligible)} eligible control days, need {n}")
    step = len(eligible) / n
    return [eligible[int(i * step)] for i in range(n)]
