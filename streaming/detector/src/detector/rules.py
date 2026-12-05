"""Detection rules (DET-05).

Input: one SymbolFeatures1m dict (with volume_z filled). Output: RuleHit(s).
Preserves existing evaluate_pump & evaluate_dump contracts, plus wash trading and cross-venue rules.
"""

from __future__ import annotations

import statistics
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any


@dataclass
class RuleHit:
    alert_type: str
    risk_score: float
    rule_version: str
    reasons: list[dict] = field(default_factory=list)


def _reason(code: str, value: Any, threshold: float | None = None, description: str | None = None) -> dict:
    return {"code": code, "value": value, "threshold": threshold, "description": description}


def _clip01(x: float) -> float:
    return max(0.0, min(1.0, float(x)))


def _saturating_margin(value: float, threshold: float) -> float:
    excess = max(0.0, value - threshold)
    scale = max(abs(threshold), 1e-6)
    return excess / (excess + scale)


def evaluate_pump(
    features: dict,
    rule: dict,
    *,
    has_news: bool | None = None,
) -> RuleHit | None:
    """pump-v1: all of volume_z, price change, taker-buy dominance and minimum activity must hold."""
    vz = features.get("volume_z")
    pct = features["price_change_pct"]
    tbr = features.get("taker_buy_ratio")
    if vz is None or tbr is None or features["trade_count"] < rule["min_trades"]:
        return None
    if (
        vz < rule["volume_z_min"]
        or pct < rule["price_change_pct_min"]
        or tbr < rule["taker_buy_ratio_min"]
    ):
        return None

    strengths = [
        _clip01(vz / (2 * rule["volume_z_min"])),
        _clip01(pct / (2 * rule["price_change_pct_min"])),
        _clip01((tbr - 0.5) / 0.5),
    ]
    reasons = [
        _reason("VOLUME_Z_HIGH", round(vz, 3), rule["volume_z_min"]),
        _reason("PRICE_SPIKE", round(pct, 3), rule["price_change_pct_min"]),
        _reason("TAKER_BUY_DOMINANT", round(tbr, 4), rule["taker_buy_ratio_min"]),
    ]
    if has_news is False:
        reasons.append(_reason("NO_NEWS", True, None, "no matching GDELT news in context window"))
    if not features.get("is_complete", True):
        reasons.append(_reason("INCOMPLETE_WINDOW", True, None, "gap or late events in window"))
    return RuleHit(
        "PUMP_SUSPECTED",
        round(0.5 + 0.5 * sum(strengths) / len(strengths), 4),
        rule["version"],
        reasons,
    )


def evaluate_dump(features: dict, rule: dict, pump_case_open: bool) -> RuleHit | None:
    """dump-v1: a sharp drop while a pump case is open for this symbol/exchange."""
    if not pump_case_open:
        return None
    pct = features["price_change_pct"]
    if pct > rule["price_change_pct_max"]:
        return None
    strength = _clip01(pct / (2 * rule["price_change_pct_max"]))
    return RuleHit(
        "DUMP_PHASE",
        round(0.5 + 0.5 * strength, 4),
        rule["version"],
        [_reason("PRICE_DROP_AFTER_PUMP", round(pct, 3), rule["price_change_pct_max"])],
    )


def evaluate_wash_trading(
    features: dict,
    *,
    qty_entropy: float,
    interval_cv: float,
    buy_sell_alternation: float = 0.0,
    volume_z_min: float = 5.0,
    max_abs_price_change_pct: float = 0.5,
    max_qty_entropy: float = 1.5,
    max_interval_cv: float = 0.5,
    min_trades: int = 10,
    version: str = "wash-v1",
) -> RuleHit | None:
    """Detect high volume with flat price, repetitive trade sizes, and robotic cadence."""
    vz = features.get("volume_z")
    if vz is None or features["trade_count"] < min_trades:
        return None
    abs_pct = abs(float(features["price_change_pct"]))
    if not (
        vz >= volume_z_min
        and abs_pct < max_abs_price_change_pct
        and qty_entropy < max_qty_entropy
        and interval_cv < max_interval_cv
    ):
        return None

    reasons = [
        _reason("VOLUME_Z_HIGH", round(vz, 3), volume_z_min),
        _reason("FLAT_PRICE", round(features["price_change_pct"], 4), max_abs_price_change_pct),
        _reason("LOW_QTY_ENTROPY", round(qty_entropy, 4), max_qty_entropy),
        _reason("REGULAR_TRADE_INTERVALS", round(interval_cv, 4), max_interval_cv),
    ]
    m_vol = _saturating_margin(vz, volume_z_min)
    m_ent = _clip01((max_qty_entropy - qty_entropy) / max(max_qty_entropy, 1e-6))
    m_cv = _clip01((max_interval_cv - interval_cv) / max(max_interval_cv, 1e-6))
    score = 0.55 + 0.32 * (0.4 * m_vol + 0.35 * m_ent + 0.25 * m_cv)
    if buy_sell_alternation >= 0.70:
        score += 0.08
        reasons.append(_reason("BUY_SELL_ALTERNATION", round(buy_sell_alternation, 4), 0.70))
    return RuleHit("WASH_TRADING_SUSPECTED", round(_clip01(score), 4), version, reasons)


class CrossVenueRule:
    """Compare same symbol across multiple exchanges in the same window."""

    def __init__(
        self,
        price_divergence_pct_pts: float = 10.0,
        share_jump_threshold: float = 0.35,
        min_share_ratio: float = 2.0,
        min_history_windows: int = 5,
        alpha: float = 0.2,
        min_total_usd: float = 100.0,
        max_cached_windows: int = 256,
        version: str = "cross-venue-v1",
    ) -> None:
        self.price_divergence_pct_pts = float(price_divergence_pct_pts)
        self.share_jump_threshold = float(share_jump_threshold)
        self.min_share_ratio = float(min_share_ratio)
        self.min_history_windows = max(2, int(min_history_windows))
        self.alpha = float(alpha)
        self.min_total_usd = float(min_total_usd)
        self.max_cached_windows = max(32, int(max_cached_windows))
        self.version = version

        self._windows: OrderedDict[tuple[str, int, int], dict[str, dict[str, Any]]] = OrderedDict()
        self._share_recorded: set[tuple[str, int, int, frozenset[str]]] = set()
        self._alerted: set[tuple[str, str, int, int]] = set()
        self._usual_shares: dict[tuple[str, int, frozenset[str]], tuple[int, dict[str, float]]] = {}

    def record_window(self, features: dict[str, Any]) -> None:
        if features.get("exchange") == "ALL":
            return
        w_key = (features["symbol"], int(features["window_start_ts_us"]), int(features["window_seconds"]))
        venues = self._windows.get(w_key)
        if venues is None:
            venues = {}
            self._windows[w_key] = venues
            while len(self._windows) > self.max_cached_windows:
                ev_key, _ = self._windows.popitem(last=False)
                self._evict_state_for_window(ev_key)
        venues[features["exchange"]] = features

    def _evict_state_for_window(self, w_key: tuple[str, int, int]) -> None:
        ev_sym, ev_ts, ev_size = w_key
        self._share_recorded = {
            item for item in self._share_recorded if not (item[0] == ev_sym and item[1] == ev_ts and item[2] == ev_size)
        }
        self._alerted = {
            item for item in self._alerted if not (item[1] == ev_sym and item[2] == ev_ts and item[3] == ev_size)
        }

    def evaluate_window_group(
        self, symbol: str, window_start_ts_us: int, window_seconds: int
    ) -> list[tuple[dict[str, Any], RuleHit]]:
        w_key = (symbol, window_start_ts_us, window_seconds)
        venues = self._windows.get(w_key)
        if not venues or len(venues) < 2:
            return []

        venue_set = frozenset(venues.keys())
        total_usd = sum(float(v.get("volume_usd") or 0.0) for v in venues.values())
        shares = (
            {ex: float(v.get("volume_usd") or 0.0) / total_usd for ex, v in venues.items()}
            if total_usd >= self.min_total_usd
            else {}
        )
        hist_key = (symbol, window_seconds, venue_set)
        hist_count, usual_map = self._usual_shares.get(hist_key, (0, {}))

        candidates = sorted(
            venues.keys(),
            key=lambda k: (abs(float(venues[k]["price_change_pct"])), float(venues[k].get("volume_z") or 0.0)),
            reverse=True,
        )
        if len(venues) == 2:
            candidates = candidates[:1]

        out: list[tuple[dict[str, Any], RuleHit]] = []
        for ex in candidates:
            target = venues[ex]
            alert_key = (ex, symbol, window_start_ts_us, window_seconds)
            if alert_key in self._alerted:
                continue
            peers = [v for oex, v in venues.items() if oex != ex]
            if not peers:
                continue

            reasons: list[dict] = []
            m_price = 0.0
            m_share = 0.0

            peer_median = statistics.median(float(p["price_change_pct"]) for p in peers)
            diff_pts = abs(float(target["price_change_pct"]) - peer_median)
            if diff_pts > self.price_divergence_pct_pts:
                m_price = _saturating_margin(diff_pts, self.price_divergence_pct_pts)
                reasons.append(
                    _reason("CROSS_VENUE_DIVERGENCE", round(diff_pts, 2), self.price_divergence_pct_pts)
                )

            if shares and hist_count >= self.min_history_windows:
                cur_share = shares[ex]
                usual = usual_map.get(ex, 1.0 / len(venues))
                jump = cur_share - usual
                ratio = cur_share / max(usual, 0.01)
                if jump > self.share_jump_threshold and ratio >= self.min_share_ratio:
                    m_share = _saturating_margin(jump, self.share_jump_threshold)
                    reasons.append(
                        _reason("CROSS_VENUE_VOLUME_SHARE", round(cur_share, 4), round(usual + self.share_jump_threshold, 4))
                    )

            if reasons:
                score = _clip01(0.56 + 0.36 * max(m_price, m_share))
                out.append((target, RuleHit("CROSS_VENUE_DIVERGENCE", round(score, 4), self.version, reasons)))
                self._alerted.add(alert_key)

        rec_key = (symbol, window_start_ts_us, window_seconds, venue_set)
        if shares and rec_key not in self._share_recorded:
            self._share_recorded.add(rec_key)
            if hist_count == 0:
                self._usual_shares[hist_key] = (1, dict(shares))
            else:
                updated = {
                    ex: (1.0 - self.alpha) * usual_map.get(ex, shares[ex]) + self.alpha * shares[ex]
                    for ex in venue_set
                }
                self._usual_shares[hist_key] = (hist_count + 1, updated)
        return out
