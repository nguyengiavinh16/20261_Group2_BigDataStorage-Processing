"""Match MongoDB cases with Sapienza ground-truth pump events into cg.gold.pump_cases."""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Mapping
from typing import Any

from cryptoguard_common.timeutil import epoch_to_us, iso_to_us


def _to_us(val: Any) -> int | None:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return epoch_to_us(val)
    return iso_to_us(str(val))


def match_cases_to_pump_events(
    cases: Iterable[Mapping[str, Any]],
    pump_events: Iterable[Mapping[str, Any]],
    tolerance_minutes: int = 15,
) -> list[dict[str, Any]]:
    tol_us = int(tolerance_minutes) * 60_000_000
    events_by_key: dict[tuple[str, str], list[tuple[str, int]]] = {}
    for ev in pump_events:
        ex = str(ev.get("exchange") or "binance").strip().lower()
        sym = str(ev.get("symbol") or "").strip().upper()
        ts_us = _to_us(ev.get("announce_ts_us") or ev.get("announced_at"))
        pid = str(ev.get("pump_id") or "")
        if sym and ts_us is not None:
            events_by_key.setdefault((ex, sym), []).append((pid, ts_us))

    matched: list[dict[str, Any]] = []
    for c in cases:
        ex = str(c.get("exchange") or "").strip().lower()
        sym = str(c.get("symbol") or "").strip().upper()
        s_us = _to_us(c.get("first_alert_ts_us") or c.get("first_alert_at"))
        e_us = _to_us(c.get("last_alert_ts_us") or c.get("last_alert_at")) or s_us
        pid_hit: str | None = None
        if s_us is not None and e_us is not None:
            best = tol_us + 1
            for pid, ev_us in events_by_key.get((ex, sym), []):
                if (s_us - tol_us) <= ev_us <= (e_us + tol_us) and abs(ev_us - s_us) < best:
                    best = abs(ev_us - s_us)
                    pid_hit = pid
        matched.append(
            {
                "case_id": str(c.get("case_id") or c.get("_id") or ""),
                "exchange": ex,
                "symbol": sym,
                "first_alert_ts_us": s_us,
                "last_alert_ts_us": e_us,
                "is_true_pump": pid_hit is not None,
                "matched_pump_id": pid_hit,
            }
        )
    return matched


def main() -> None:
    parser = argparse.ArgumentParser(description="Match cases against silver pump_events.")
    parser.add_argument("--tolerance-minutes", type=int, default=15)
    parser.parse_args()
