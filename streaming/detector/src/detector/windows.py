"""Event-time tumbling windows producing SymbolFeatures1m + micro-structure metrics."""

from __future__ import annotations

import math
from collections import Counter
from dataclasses import dataclass, field
from typing import Any

from cryptoguard_common.features import window_features
from cryptoguard_common.timeutil import floor_to_window, now_us

_MAX_MICRO_SAMPLES = 4096


@dataclass
class WindowMicroStats:
    qty_entropy: float = 0.0
    buy_sell_alternation: float = 0.0
    interval_cv: float = 1.0


@dataclass
class _WindowBucket:
    symbol: str
    exchange: str
    window_seconds: int
    window_start_ts_us: int
    replay_run_id: str | None = None
    trades: list[dict[str, Any]] = field(default_factory=list)
    is_complete: bool = True


def compute_micro_stats(trades: list[dict[str, Any]]) -> WindowMicroStats:
    """Compute qty Shannon entropy, buy/sell alternation, and inter-arrival CV for wash trading."""
    if not trades:
        return WindowMicroStats()
    ordered = sorted(trades, key=lambda t: (t["event_ts_us"], str(t["trade_id"])))
    sample = ordered[:_MAX_MICRO_SAMPLES]

    buckets = Counter(f"{float(t['qty']):.4g}" for t in sample)
    total = len(sample)
    entropy = 0.0
    for cnt in buckets.values():
        p = cnt / total
        if p > 0:
            entropy -= p * math.log2(p)

    sides = [t["taker_side"] for t in sample if t.get("taker_side") in ("buy", "sell")]
    if len(sides) >= 2:
        flips = sum(1 for i in range(1, len(sides)) if sides[i] != sides[i - 1])
        alternation = flips / (len(sides) - 1)
    else:
        alternation = 0.0

    ts_list = [int(t["event_ts_us"]) for t in sample]
    if len(ts_list) >= 3:
        deltas = [ts_list[i] - ts_list[i - 1] for i in range(1, len(ts_list))]
        mean_dt = sum(deltas) / len(deltas)
        if mean_dt > 0:
            var = sum((d - mean_dt) ** 2 for d in deltas) / len(deltas)
            interval_cv = math.sqrt(var) / mean_dt
        else:
            interval_cv = 0.0
    else:
        interval_cv = 1.0

    return WindowMicroStats(
        qty_entropy=round(entropy, 6),
        buy_sell_alternation=round(alternation, 6),
        interval_cv=round(interval_cv, 6),
    )


class TumblingWindowAggregator:
    """Event-time tumbling window aggregator with watermark and late-event detection."""

    def __init__(
        self,
        window_sizes_s: tuple[int, ...] | list[int] = (60, 300),
        watermark_seconds: int = 5,
    ) -> None:
        self.window_sizes_s = tuple(sorted({int(w) for w in window_sizes_s}))
        self.watermark_us = int(watermark_seconds) * 1_000_000
        self._buckets: dict[tuple[str, str, int, int], _WindowBucket] = {}
        self._max_event_ts_us: dict[tuple[str, str], int] = {}
        self._watermark_ts_us: dict[tuple[str, str], int] = {}

    def active_keys(self) -> list[tuple[str, str]]:
        return sorted({(b.exchange, b.symbol) for b in self._buckets.values()})

    def add_trade(
        self, trade: dict[str, Any]
    ) -> tuple[list[tuple[dict[str, Any], WindowMicroStats]], bool]:
        exchange = trade["exchange"]
        symbol = trade["symbol"]
        ts_us = int(trade["event_ts_us"])
        key_pair = (exchange, symbol)

        wm = self._watermark_ts_us.get(key_pair)
        is_late = wm is not None and ts_us < wm
        if is_late:
            # Mark any open bucket covering this late timestamp as incomplete, and signal late
            for w_sec in self.window_sizes_s:
                w_start = floor_to_window(ts_us, w_sec)
                b = self._buckets.get((exchange, symbol, w_sec, w_start))
                if b is not None:
                    b.is_complete = False
            return [], True

        prev_max = self._max_event_ts_us.get(key_pair, ts_us)
        new_max = max(prev_max, ts_us)
        self._max_event_ts_us[key_pair] = new_max
        new_wm = new_max - self.watermark_us
        self._watermark_ts_us[key_pair] = max(wm or new_wm, new_wm)

        for w_sec in self.window_sizes_s:
            w_start = floor_to_window(ts_us, w_sec)
            b_key = (exchange, symbol, w_sec, w_start)
            bucket = self._buckets.get(b_key)
            if bucket is None:
                bucket = _WindowBucket(
                    symbol=symbol,
                    exchange=exchange,
                    window_seconds=w_sec,
                    window_start_ts_us=w_start,
                    replay_run_id=trade.get("replay_run_id"),
                )
                self._buckets[b_key] = bucket
            bucket.trades.append(trade)

        closed = self._close_ready(self._watermark_ts_us[key_pair], exchange=exchange, symbol=symbol)
        return closed, False

    def _close_ready(
        self, watermark_us: int, *, exchange: str | None = None, symbol: str | None = None
    ) -> list[tuple[dict[str, Any], WindowMicroStats]]:
        ready_keys: list[tuple[str, str, int, int]] = []
        for b_key, bucket in self._buckets.items():
            if exchange and bucket.exchange != exchange:
                continue
            if symbol and bucket.symbol != symbol:
                continue
            w_end = bucket.window_start_ts_us + bucket.window_seconds * 1_000_000
            if watermark_us >= w_end:
                ready_keys.append(b_key)

        ready_keys.sort(key=lambda k: (k[3], k[2], k[0], k[1]))
        out: list[tuple[dict[str, Any], WindowMicroStats]] = []
        computed_ts = now_us()
        for b_key in ready_keys:
            bucket = self._buckets.pop(b_key)
            feats = window_features(
                bucket.trades,
                symbol=bucket.symbol,
                exchange=bucket.exchange,
                window_seconds=bucket.window_seconds,
                window_start_ts_us=bucket.window_start_ts_us,
                computed_at_ts_us=computed_ts,
                is_complete=bucket.is_complete,
                replay_run_id=bucket.replay_run_id,
            )
            if feats is not None:
                out.append((feats, compute_micro_stats(bucket.trades)))
        return out

    def flush_all(self) -> list[tuple[dict[str, Any], WindowMicroStats]]:
        keys = sorted(self._buckets.keys(), key=lambda k: (k[3], k[2], k[0], k[1]))
        out: list[tuple[dict[str, Any], WindowMicroStats]] = []
        computed_ts = now_us()
        for b_key in keys:
            bucket = self._buckets.pop(b_key)
            feats = window_features(
                bucket.trades,
                symbol=bucket.symbol,
                exchange=bucket.exchange,
                window_seconds=bucket.window_seconds,
                window_start_ts_us=bucket.window_start_ts_us,
                computed_at_ts_us=computed_ts,
                is_complete=bucket.is_complete,
                replay_run_id=bucket.replay_run_id,
            )
            if feats is not None:
                out.append((feats, compute_micro_stats(bucket.trades)))
        return out
