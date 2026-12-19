"""Pure R3 V2 branches. Optional evidence may support a pump but cannot open a case."""

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, replace
from itertools import pairwise
from math import isfinite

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
    wash_min_trades: int
    wash_repeat_min: float
    model_score_min: float
    model_boost: float

    def __post_init__(self):
        for name in ("cross_price_ratio_min", "cross_volume_ratio_min"):
            value = getattr(self, name)
            if not _positive(value) or value <= 1:
                raise ValueError(f"{name} must be finite and greater than one")
        for name in ("cross_boost", "wash_repeat_min", "model_score_min", "model_boost"):
            value = getattr(self, name)
            if not _positive(value) or value > 1:
                raise ValueError(f"{name} must be in (0, 1]")
        if type(self.wash_min_trades) is not int or self.wash_min_trades < 3:
            raise ValueError("wash_min_trades must permit at least two intervals")


def _venue_minute(row: dict) -> bool:
    return (
        row["exchange"] != "ALL"
        and row["window_seconds"] == 60
        and row["is_complete"]
        and row["trade_count"] > 0
        and _positive(row["close"])
        and _positive(row["volume_usd"])
    )


def cross_venue(feature: dict, peers: Iterable[dict], rules: OptionalRules) -> Signal:
    """DET-09. Compare price and USD volume to the same peer in the same minute."""
    key = DecisionKey.from_feature(feature)
    result = Signal(key, "cross", "cross-v1", 0.0, eligible=False)
    if not _venue_minute(feature):
        return result
    matches = []
    for row in peers:
        venue = row["exchange"]
        if venue == key.exchange or not _venue_minute(row):
            continue
        if DecisionKey.from_feature(row) != replace(key, exchange=venue):
            continue
        price = feature["close"] / row["close"]
        volume = feature["volume_usd"] / row["volume_usd"]
        if not isfinite(price) or not isfinite(volume):
            continue
        result = replace(result, eligible=True)
        if price >= rules.cross_price_ratio_min and volume >= rules.cross_volume_ratio_min:
            matches.append((price, volume, venue))
    if not matches:
        return result
    # Stable tie-break across input order. More peers never multiply the boost.
    price, volume, venue = max(matches)
    reason = {
        "code": "CROSS_VENUE_DIVERGENCE",
        "value": price,
        "threshold": rules.cross_price_ratio_min,
        "description": (
            f"Close ratio vs {venue}. USD volume ratio {volume:.6g} "
            f"(minimum {rules.cross_volume_ratio_min:.6g}) in the same minute."
        ),
    }
    return replace(result, score=rules.cross_boost, reasons=(reason,))


def wash_stats(trades: Iterable[dict]) -> dict:
    """DET-10. Modal size and positive interval shares in one deduplicated venue minute."""
    quantities = Counter()
    times = []
    for trade in trades:
        quantities[trade["qty"]] += 1
        times.append(trade["event_ts_us"])
    gaps = Counter(b - a for a, b in pairwise(sorted(times)) if b > a)
    count = len(times)

    def repeated_share(frequencies: Counter, total: int) -> float:
        highest = max(frequencies.values(), default=0)
        return highest / total if highest >= 2 else 0.0

    return {
        "trade_count": count,
        "qty_repeat": repeated_share(quantities, count),
        "interval_repeat": repeated_share(gaps, count - 1),
    }


def wash_trading(feature: dict, stats: dict | None, rules: OptionalRules) -> Signal:
    """Diagnostic only. Public prints cannot identify owners or establish self-trades."""
    result = Signal(DecisionKey.from_feature(feature), "wash", "wash-v1", 0.0, eligible=False)
    if (
        not stats
        or not _venue_minute(feature)
        or stats["trade_count"] != feature["trade_count"]
        or stats["trade_count"] < rules.wash_min_trades
    ):
        return result
    repeat = min(stats["qty_repeat"], stats["interval_repeat"])
    if repeat < rules.wash_repeat_min:
        return replace(result, eligible=True)
    evidence = {**stats, "threshold": rules.wash_repeat_min}
    return replace(result, score=repeat, reasons=(evidence,), eligible=True)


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
