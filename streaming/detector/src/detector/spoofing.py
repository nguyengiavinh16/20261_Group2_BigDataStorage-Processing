"""Order-book spoofing / layering detector for raw.depth.binance snapshots."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from cryptoguard_common.timeutil import now_us
from detector.cases import CaseTracker, build_alert
from detector.rules import RuleHit


@dataclass
class _TrackedWall:
    side: str
    price: float
    peak_usd: float
    appeared_ts_us: int
    last_seen_ts_us: int


class SpoofingDetector:
    """Detect large order-book walls placed and cancelled rapidly without matching trade volume."""

    def __init__(
        self,
        wall_usd_threshold: float = 50_000.0,
        max_lifetime_us: int = 10_000_000,
        min_cancel_ratio: float = 0.8,
        case_merge_minutes: int = 30,
    ) -> None:
        self.wall_usd_threshold = float(wall_usd_threshold)
        self.max_lifetime_us = int(max_lifetime_us)
        self.min_cancel_ratio = float(min_cancel_ratio)
        self._active_walls: dict[tuple[str, str, str, float], _TrackedWall] = {}
        self._cases = CaseTracker(case_merge_minutes)

    def process_depth_snapshot(
        self,
        exchange: str,
        symbol: str,
        ts_us: int,
        bids: list[tuple[float, float] | list[Any]],
        asks: list[tuple[float, float] | list[Any]],
        recent_traded_usd: float = 0.0,
        replay_run_id: str | None = None,
    ) -> list[dict[str, Any]]:
        ex = exchange.strip().lower()
        sym = symbol.strip().upper()
        alerts: list[dict[str, Any]] = []

        current_levels: dict[tuple[str, float], float] = {}
        for side_name, raw_levels in (("bid", bids), ("ask", asks)):
            for lvl in raw_levels:
                px = float(lvl[0])
                qty = float(lvl[1])
                usd = px * qty
                if px > 0 and usd > 0:
                    current_levels[(side_name, px)] = usd

        for (side_name, px), usd in current_levels.items():
            key = (ex, sym, side_name, px)
            if usd >= self.wall_usd_threshold:
                existing = self._active_walls.get(key)
                if existing is None:
                    self._active_walls[key] = _TrackedWall(side_name, px, usd, ts_us, ts_us)
                else:
                    existing.peak_usd = max(existing.peak_usd, usd)
                    existing.last_seen_ts_us = ts_us

        to_remove: list[tuple[str, str, str, float]] = []
        for key, wall in self._active_walls.items():
            if key[0] != ex or key[1] != sym:
                continue
            cur_usd = current_levels.get((wall.side, wall.price), 0.0)
            drop_ratio = 1.0 - (cur_usd / max(wall.peak_usd, 1.0))
            if drop_ratio >= self.min_cancel_ratio:
                lifetime_us = ts_us - wall.appeared_ts_us
                to_remove.append(key)
                if 0 < lifetime_us <= self.max_lifetime_us and recent_traded_usd < (wall.peak_usd * 0.25):
                    risk = min(
                        0.95,
                        round(0.62 + 0.25 * min(1.0, wall.peak_usd / (self.wall_usd_threshold * 4.0)), 4),
                    )
                    hit = RuleHit(
                        alert_type="SPOOFING_SUSPECTED",
                        risk_score=risk,
                        rule_version="spoof-v1",
                        reasons=[
                            {
                                "code": "LARGE_ORDER_WALL_CANCELLED",
                                "value": round(wall.peak_usd, 2),
                                "threshold": round(self.wall_usd_threshold, 2),
                                "description": (
                                    f"{wall.side.upper()} wall ${wall.peak_usd:,.0f} @ {wall.price} "
                                    f"cancelled after {lifetime_us // 1000}ms"
                                ),
                            }
                        ],
                    )
                    case_id = self._cases.assign(sym, ex, wall.appeared_ts_us, ts_us, hit.alert_type)
                    feats = {
                        "symbol": sym,
                        "exchange": ex,
                        "window_start_ts_us": wall.appeared_ts_us,
                        "window_end_ts_us": ts_us,
                        "replay_run_id": replay_run_id,
                    }
                    det_us = ts_us if replay_run_id else now_us()
                    alerts.append(build_alert(hit, feats, case_id, detected_at_ts_us=det_us))
            elif (ts_us - wall.appeared_ts_us) > self.max_lifetime_us * 3:
                to_remove.append(key)

        for key in to_remove:
            self._active_walls.pop(key, None)
        return alerts
