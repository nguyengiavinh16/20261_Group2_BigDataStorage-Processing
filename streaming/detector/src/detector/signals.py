"""Pure R3 V2 branches. Optional evidence may support a pump but cannot open a case."""

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, replace
from itertools import pairwise
from math import fsum, isfinite, log2

from cryptoguard_common.timeutil import US_PER_SECOND
from detector.baseline import ScoredFeature
from detector.onchain import REASON, inflow_reason
from detector.rules import RuleHit


@dataclass(frozen=True)
class DecisionKey:
    mode: str
    replay_run_id: str | None
    symbol: str
    exchange: str
    window_start_ts_us: int
    window_end_ts_us: int

    @classmethod
    def from_feature(cls, feature: dict) -> "DecisionKey":
        run = feature.get("replay_run_id")
        return cls(
            "live" if run is None else "replay",
            run,
            feature["symbol"],
            feature["exchange"],
            feature["window_start_ts_us"],
            feature["window_end_ts_us"],
        )


@dataclass(frozen=True)
class Signal:
    """Score is absolute for the primary rule and incremental for optional evidence."""

    key: DecisionKey
    branch: str
    version: str
    score: float
    reasons: tuple[dict, ...] = ()
    eligible: bool = True
    model_version: str | None = None

    @classmethod
    def from_hit(cls, feature: dict, hit: RuleHit) -> "Signal":
        branch = {"PUMP_SUSPECTED": "pump", "DUMP_PHASE": "dump"}[hit.alert_type]
        return cls(
            DecisionKey.from_feature(feature),
            branch,
            hit.rule_version,
            hit.risk_score,
            tuple(hit.reasons),
        )


def _positive(value) -> bool:
    return type(value) in (float, int) and 0 < value < float("inf")


@dataclass(frozen=True)
class OptionalRules:
    cross_price_ratio_min: float
    cross_volume_ratio_min: float
    cross_boost: float
    cross_min_trades: int
    cross_min_volume_usd: float
    wash_min_trades: int
    wash_repeat_min: float
    wash_min_volume_usd: float
    wash_max_range_pct: float
    wash_max_entropy_bits: float
    wash_min_alternation: float
    model_score_min: float
    model_boost: float

    def __post_init__(self):
        for name in ("cross_price_ratio_min", "cross_volume_ratio_min"):
            value = getattr(self, name)
            if not _positive(value) or value <= 1:
                raise ValueError(f"{name} must be finite and greater than one")
        for name in (
            "cross_boost",
            "wash_repeat_min",
            "wash_min_alternation",
            "model_score_min",
            "model_boost",
        ):
            value = getattr(self, name)
            if not _positive(value) or value > 1:
                raise ValueError(f"{name} must be in (0, 1]")
        for name in (
            "cross_min_volume_usd",
            "wash_min_volume_usd",
            "wash_max_range_pct",
            "wash_max_entropy_bits",
        ):
            if not _positive(getattr(self, name)):
                raise ValueError(f"{name} must be finite and positive")
        if type(self.cross_min_trades) is not int or self.cross_min_trades < 1:
            raise ValueError("cross_min_trades must be a positive integer")
        if type(self.wash_min_trades) is not int or self.wash_min_trades < 3:
            raise ValueError("wash_min_trades must permit at least two intervals")


def _venue_minute(row: dict, min_trades: int, min_usd: float) -> bool:
    minute_us = 60 * US_PER_SECOND
    return (
        row["exchange"] != "ALL"
        and row["window_seconds"] == 60
        and row["window_start_ts_us"] % minute_us == 0
        and row["window_end_ts_us"] - row["window_start_ts_us"] == minute_us
        and row["is_complete"]
        and row["trade_count"] >= min_trades
        and _positive(row["close"])
        and _positive(row["volume_usd"])
        and row["volume_usd"] >= min_usd
    )


def cross_venue(feature: dict, peers: Iterable[dict], rules: OptionalRules) -> Signal:
    """DET-09. Require both ratios against a strict majority of liquid peers."""
    key = DecisionKey.from_feature(feature)
    result = Signal(key, "cross", "cross-v2", 0.0, eligible=False)
    if not _venue_minute(feature, rules.cross_min_trades, rules.cross_min_volume_usd):
        return result

    # One vote per venue. Conflicting snapshots have no authoritative ordering here.
    votes = {}
    for row in peers:
        venue = row["exchange"]
        if venue in (key.exchange, "ALL"):
            continue
        if DecisionKey.from_feature(row) != replace(key, exchange=venue):
            continue
        if not _venue_minute(row, rules.cross_min_trades, rules.cross_min_volume_usd):
            votes[venue] = None
            continue
        price = feature["close"] / row["close"]
        volume = feature["volume_usd"] / row["volume_usd"]
        ratios = (price, volume)
        if not isfinite(price) or not isfinite(volume) or votes.setdefault(venue, ratios) != ratios:
            votes[venue] = None

    valid = {name: ratios for name, ratios in votes.items() if ratios is not None}
    if not valid:
        return result
    matches = [
        (price, volume, venue)
        for venue, (price, volume) in valid.items()
        if price >= rules.cross_price_ratio_min and volume >= rules.cross_volume_ratio_min
    ]
    if 2 * len(matches) <= len(valid):
        return replace(result, eligible=True)
    # Report a conservative price ratio and that same peer's volume, never two extrema.
    price, volume, venue = min(matches)
    supporters = ", ".join(sorted(v for _, _, v in matches))
    reason = {
        "code": "CROSS_VENUE_DIVERGENCE",
        "value": price,
        "threshold": rules.cross_price_ratio_min,
        "description": (
            f"Close ratio vs {venue}. USD volume ratio {volume:.6g} "
            f"(minimum {rules.cross_volume_ratio_min:.6g}). "
            f"Both tests met for {len(matches)}/{len(valid)} peers ({supporters})."
        ),
    }
    return replace(result, eligible=True, score=rules.cross_boost, reasons=(reason,))


def wash_stats(trades: Iterable[dict]) -> dict:
    """DET-10. Exact size entropy (bits), timing and side changes after deduplication."""
    rows = sorted(trades, key=lambda t: (t["event_ts_us"], str(t.get("trade_id", ""))))
    count = len(rows)
    quantities = Counter(t["qty"] for t in rows)
    entropy = fsum(n / count * log2(count / n) for n in quantities.values())
    gaps = Counter()
    changes = 0
    for left, right in pairwise(rows):
        gap = right["event_ts_us"] - left["event_ts_us"]
        if gap > 0:
            gaps[gap] += 1
            # Simultaneous prints and unknown sides never supply alternation evidence.
            changes += {left.get("taker_side"), right.get("taker_side")} == {"buy", "sell"}

    def repeated_share(frequencies: Counter, total: int) -> float:
        highest = max(frequencies.values(), default=0)
        return highest / total if highest >= 2 else 0.0

    return {
        "trade_count": count,
        "known_sides": sum(t.get("taker_side") in ("buy", "sell") for t in rows),
        "qty_repeat": repeated_share(quantities, count),
        "qty_entropy_bits": entropy,
        "interval_repeat": repeated_share(gaps, count - 1),
        "alternation": changes / max(1, count - 1),
    }


def wash_trading(feature: dict, stats: dict | None, rules: OptionalRules) -> Signal:
    """Diagnostic only. Public prints cannot identify owners or establish self-trades."""
    result = Signal(DecisionKey.from_feature(feature), "wash", "wash-v2", 0.0, eligible=False)
    if (
        not stats
        or not _venue_minute(feature, rules.wash_min_trades, rules.wash_min_volume_usd)
        or stats["trade_count"] != feature["trade_count"]
        or stats["known_sides"] < rules.wash_min_trades
        or not _positive(feature["low"])
        or not _positive(feature["high"])
        or feature["high"] < feature["low"]
    ):
        return result
    # A flat close can conceal a round trip. Measure the full high-low excursion.
    range_pct = (feature["high"] - feature["low"]) / feature["low"] * 100
    repeat = min(stats["qty_repeat"], stats["interval_repeat"])
    if (
        repeat < rules.wash_repeat_min
        or stats["qty_entropy_bits"] > rules.wash_max_entropy_bits
        or stats["alternation"] < rules.wash_min_alternation
        or range_pct > rules.wash_max_range_pct
    ):
        return replace(result, eligible=True)
    evidence = {
        **stats,
        "volume_usd": feature["volume_usd"],
        "range_pct": range_pct,
        "threshold": rules.wash_repeat_min,
    }
    score = min(repeat, stats["alternation"])
    return replace(result, score=score, reasons=(evidence,), eligible=True)


def model_signal(
    feature: dict, score: float | None, version: str | None, rules: OptionalRules
) -> Signal:
    """DET-11 fixture adapter. Never infer or invent an R5 model version."""
    result = Signal(DecisionKey.from_feature(feature), "model", "model-v1", 0.0)
    if (
        not isinstance(version, str)
        or not version.strip()
        or type(score) not in (float, int)
        or not 0 <= score <= 1
    ):
        return replace(result, eligible=False)
    if score < rules.model_score_min:
        return result
    reason = {"code": "MODEL_SCORE_HIGH", "value": score, "threshold": rules.model_score_min}
    return replace(result, score=rules.model_boost, reasons=(reason,), model_version=version)


def wallet_signal(scored: ScoredFeature, detected_at_ts_us: int) -> Signal:
    key = DecisionKey.from_feature(scored.feature)
    reason = inflow_reason(scored, detected_at_ts_us=detected_at_ts_us)
    if reason is None:
        return Signal(key, "wallet", "inflow-v1", 0.0, eligible=False)
    settings = scored.inflow.window.settings
    return Signal(key, "wallet", settings.rule_version, settings.max_boost, (reason,))


_APPROVED = {"cross": "CROSS_VENUE_DIVERGENCE", "model": "MODEL_SCORE_HIGH", "wallet": REASON}


def fuse(primary: Signal, signals: Iterable[Signal]) -> Signal:
    """Add each approved reason once. Only the downstream alert builder maps severity."""
    if primary.branch != "pump" or not primary.eligible:
        return primary
    seen = {r["code"] for r in primary.reasons}
    accepted = {}
    for signal in signals:
        code = _APPROVED.get(signal.branch)
        if (
            code is None
            or code in seen
            or signal.key != primary.key
            or not signal.eligible
            or not 0 < signal.score <= 1
            or len(signal.reasons) != 1
            or signal.reasons[0].get("code") != code
        ):
            continue
        # Conflicting deliveries for one branch are ambiguous. Keep the primary intact.
        if signal.branch in accepted and accepted[signal.branch] != signal:
            accepted[signal.branch] = None
        else:
            accepted[signal.branch] = signal
    additions = [accepted[name] for name in _APPROVED if accepted.get(name)]
    if not additions:
        return primary
    return replace(
        primary,
        score=min(1.0, round(primary.score + sum(s.score for s in additions), 4)),
        version="+".join([primary.version, *(s.version for s in additions)]),
        reasons=primary.reasons + tuple(s.reasons[0] for s in additions),
        model_version=next(
            (s.model_version for s in additions if s.branch == "model"), primary.model_version
        ),
    )
