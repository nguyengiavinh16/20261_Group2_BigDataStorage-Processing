"""Pure logic of the MLlib retraining loop: features, labels, split, metrics, promotion gate. No Spark.

The Spark job (cg_ml.jobs.train_mllib) evaluates FEATURE_SQL and LABEL rules on gold.symbol_features_1m;
the functions here are the reference for the Spark parity tests.

Feature order and label bands match cg_ml.training.dataset
(FEATURE_COLUMNS, label window [-2, +10] min) so MLlib and the existing sklearn/XGBoost path are
comparable. R5 owns any change; R3 must agree if the detector is to score the same features online.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone

MINUTE_US = 60_000_000
DAY_US = 86_400_000_000

# Same names/order as cg_ml.training.dataset.FEATURE_COLUMNS (tested).
FEATURE_SQL: dict[str, str] = {
    "price_change_pct": "CAST(price_change_pct AS DOUBLE)",
    "volume_z": "CAST(volume_z AS DOUBLE)",
    "taker_buy_ratio": "CAST(taker_buy_ratio AS DOUBLE)",
    "log_trade_count": "log1p(CAST(trade_count AS DOUBLE))",
    "log_volume_ratio": (
        "CASE WHEN baseline_volume_usd > 0 THEN log1p(volume_usd / baseline_volume_usd) END"
    ),
    "range_pct": "CASE WHEN open > 0 THEN (high - low) / open * 100 END",
    "close_vs_vwap_pct": "CASE WHEN vwap > 0 THEN (close - vwap) / vwap * 100 END",
}
FEATURE_COLUMNS = tuple(FEATURE_SQL)


def _num(v) -> float | None:
    if v is None:
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def feature_row(r: Mapping) -> dict[str, float | None]:
    """Python twin of FEATURE_SQL for one gold row (None where Spark yields NULL)."""
    o, h, low, c, vw = (_num(r.get(k)) for k in ("open", "high", "low", "close", "vwap"))
    base, vol, n = (
        _num(r.get("baseline_volume_usd")),
        _num(r.get("volume_usd")),
        _num(r.get("trade_count")),
    )
    return {
        "price_change_pct": _num(r.get("price_change_pct")),
        "volume_z": _num(r.get("volume_z")),
        "taker_buy_ratio": _num(r.get("taker_buy_ratio")),
        "log_trade_count": math.log1p(n) if n is not None else None,
        "log_volume_ratio": (
            math.log1p(vol / base) if base and base > 0 and vol is not None else None
        ),
        "range_pct": (h - low) / o * 100
        if o and o > 0 and h is not None and low is not None
        else None,
        "close_vs_vwap_pct": (c - vw) / vw * 100 if vw and vw > 0 and c is not None else None,
    }


@dataclass(frozen=True)
class Event:
    pump_id: str
    symbol: str
    exchange: str | None  # None/"ALL" = any exchange of the symbol
    announce_ts_us: int
    source: str
    domain: str = "gold"  # history, live, or a specific replay
    is_pump: bool = True  # False is a reviewed negative at this exact minute


@dataclass(frozen=True)
class Plan:
    model_name: str
    window_days: int
    holdout_days: int
    exchanges: tuple[str, ...]
    label_before_min: int
    label_after_min: int
    ambiguous_before_min: int
    ambiguous_after_min: int
    purge_min: int
    threshold: float
    gbt: dict = field(default_factory=dict)
    kmeans: dict = field(default_factory=dict)
    gate: dict = field(default_factory=dict)
    synthetic_dirs: tuple[str, ...] = ()
    history_days: int = 7
    rule: dict = field(default_factory=dict)
    analyst_table: str | None = None

    def __post_init__(self):
        if not 0 < self.holdout_days < self.window_days or self.history_days < 0:
            raise ValueError("invalid training/holdout window")
        if not (
            0 <= self.label_before_min <= self.ambiguous_before_min
            and 0 <= self.label_after_min <= self.ambiguous_after_min
            and self.purge_min >= 0
        ):
            raise ValueError("invalid label bands or purge")
        if not 0 < self.threshold <= 1 or not 0 < self.kmeans.get("quantile", 0.999) <= 1:
            raise ValueError("invalid threshold or quantile")
        if self.kmeans.get("k", 8) < 2:
            raise ValueError("KMeans needs k >= 2")

    @classmethod
    def from_config(cls, cfg: Mapping) -> Plan:
        m = cfg["mllib"]
        return cls(
            model_name=m["model_name"],
            window_days=int(m["window_days"]),
            holdout_days=int(m["holdout_days"]),
            exchanges=tuple(m["exchanges"]),
            label_before_min=int(m["label_before_minutes"]),
            label_after_min=int(m["label_after_minutes"]),
            ambiguous_before_min=int(m["ambiguous_before_minutes"]),
            ambiguous_after_min=int(m["ambiguous_after_minutes"]),
            purge_min=int(m["purge_minutes"]),
            threshold=float(m["threshold"]),
            gbt=dict(m.get("gbt", {})),
            kmeans=dict(m.get("kmeans", {})),
            gate=dict(m.get("gate", {})),
            synthetic_dirs=tuple(m.get("synthetic_dirs") or ()),
            history_days=min(
                int(m.get("history_days", m["window_days"])),
                int(cfg.get("data_budget", {}).get("max_days_history", m["window_days"])),
            ),
            rule=dict(cfg.get("detector", {}).get("pump_rule", {})),
            analyst_table=m.get("analyst_table"),
        )

    def window(self, as_of: date) -> tuple[date, date]:
        """Inclusive [start, end] days of gold rows to read: the window_days ending at as_of."""
        return as_of - timedelta(days=self.window_days - 1), as_of


def _matches(e: Event, symbol: str, exchange: str, domain: str = "gold") -> bool:
    return (
        e.domain == domain
        and e.symbol == symbol
        and (e.exchange in (None, "", "ALL") or e.exchange == exchange)
    )


def label(
    window_start_us: int,
    symbol: str,
    exchange: str,
    events: Iterable[Event],
    plan: Plan,
    domain: str = "gold",
) -> int | None:
    """1 inside [-before, +after] of an event, None (dropped from training) in the wider ambiguous
    band. Live minutes outside these bands require an explicit review for label 0."""
    reviewed = False
    ambiguous = False
    for e in events:
        if not _matches(e, symbol, exchange, domain):
            continue
        d = window_start_us - e.announce_ts_us
        if not e.is_pump:
            reviewed |= d == 0
            continue
        if -plan.label_before_min * MINUTE_US <= d <= plan.label_after_min * MINUTE_US:
            return 1
        if -plan.ambiguous_before_min * MINUTE_US <= d <= plan.ambiguous_after_min * MINUTE_US:
            ambiguous = True
    return None if ambiguous or (domain == "live" and not reviewed) else 0


def holdout_cutoff_us(days: Sequence[date], plan: Plan) -> int:
    """Start of the holdout: the last holdout_days of the window. Rows within purge_min before it are
    dropped from training (features of neighbouring minutes are correlated)."""
    if len(set(days)) <= plan.holdout_days:
        raise ValueError(
            f"need more than holdout_days={plan.holdout_days} distinct days, got {len(set(days))}"
        )
    first_test = sorted(set(days))[-plan.holdout_days]
    return (
        int(
            datetime(
                first_test.year, first_test.month, first_test.day, tzinfo=timezone.utc
            ).timestamp()
        )
        * 1_000_000
    )


def split_of(window_start_us: int, cutoff_us: int, plan: Plan) -> str | None:
    if window_start_us >= cutoff_us:
        return "test"
    if window_start_us >= cutoff_us - plan.purge_min * MINUTE_US:
        return None
    return "train"


def class_weight(n_pos: int, n_neg: int) -> float:
    """Weight of a positive row so both classes carry the same total weight (MLlib weightCol)."""
    if n_pos <= 0:
        raise ValueError("no positive rows: add pump days (history, synthetic) before training")
    return max(1.0, n_neg / n_pos)


def event_metrics(
    alerts: Iterable[tuple[str, str, int, str]], events: Sequence[Event], test_days: int, plan: Plan
) -> dict[str, float]:
    """Event-level recall and false alerts/day. alerts = (symbol, exchange, window_start_us, domain)
    where the model fired on the holdout; events = the events inside the holdout. An alert matches an
    event inside its labelled or ambiguous band."""
    alerts = list(alerts)
    events = [e for e in events if e.is_pump]
    lo, hi = -plan.ambiguous_before_min * MINUTE_US, plan.ambiguous_after_min * MINUTE_US
    hit, matched = set(), set()
    for i, (sym, ex, ws, dom) in enumerate(alerts):
        for e in events:
            if _matches(e, sym, ex, dom) and lo <= ws - e.announce_ts_us <= hi:
                hit.add((e.domain, e.pump_id))
                matched.add(i)
    n = len(events)
    return {
        "test_events": float(n),
        "event_recall": len(hit) / n if n else float("nan"),
        "alerts": float(len(alerts)),
        "false_alerts_per_day": (len(alerts) - len(matched)) / max(test_days, 1),
    }


def decide(
    challenger: Mapping[str, float], champion: Mapping[str, float] | None, plan: Plan
) -> tuple[bool, list[str]]:
    """A tie keeps the incumbent. The old max_pr_auc_drop cannot authorize a loss."""
    g, reasons = plan.gate, []
    required = max(1, int(g.get("min_test_events", 1)))
    for key, lower, upper in (
        ("test_events", required, math.inf),
        ("event_recall", g.get("min_event_recall", 0.0), 1.0),
        ("false_alerts_per_day", 0, g.get("max_false_alerts_per_day", math.inf)),
        ("pr_auc", g.get("min_pr_auc", 0.0), 1.0),
    ):
        value = challenger.get(key, math.nan)
        if not math.isfinite(value) or not lower <= value <= upper:
            reasons.append(f"{key}={value} outside [{lower}, {upper}]")
    real_events = challenger.get("real_test_events", math.nan)
    if not math.isfinite(real_events) or real_events < required:
        reasons.append(f"need {required} real holdout events")
    if challenger.get("live_days", 0) > 0:
        rate = challenger.get("live_unmatched_per_day", math.nan)
        if not math.isfinite(rate) or rate > g.get(
            "max_live_unmatched_per_day", g.get("max_false_alerts_per_day", math.inf)
        ):
            reasons.append(f"live_unmatched_per_day={rate} above limit or unavailable")
    if champion is not None:
        old = champion.get("pr_auc", math.nan)
        gain = challenger.get("pr_auc", math.nan) - old
        if not math.isfinite(old) or not 0 <= old <= 1:
            reasons.append("champion pr_auc unavailable")
        elif gain <= 0 or gain < max(0.0, g.get("min_pr_auc_gain", 0.0)):
            reasons.append(f"pr_auc tied with or below champion or insufficient gain ({gain:.6f})")
    return not reasons, reasons


def summarize_alerts(counts: Mapping, name: str, n: int, delays: list[float]) -> dict:
    """Live unmatched alerts are an operational proxy, not confirmed errors."""
    from statistics import median

    alerts = counts[name + "alerts"]
    return {
        "test_events": float(n),
        "event_recall": len(delays) / n if n else math.nan,
        "alerts": float(alerts),
        "precision": counts[name + "matched"] / counts[name + "assessed"]
        if counts[name + "assessed"]
        else math.nan,
        "median_delay_s": median(delays) if delays else math.nan,
        "false_alerts_per_day": counts[name + "false"] / counts["control_days"]
        if counts["control_days"]
        else math.nan,
        "live_alerts": float(counts[name + "live_alerts"]),
        "live_unmatched_per_day": counts[name + "live_unmatched"] / counts["live_days"]
        if counts["live_days"]
        else math.nan,
    }
