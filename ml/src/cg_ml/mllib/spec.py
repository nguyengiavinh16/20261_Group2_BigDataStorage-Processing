"""Pure logic of the MLlib retraining loop: features, labels, split, metrics, promotion gate. No Spark.

The Spark job (cg_ml.jobs.train_mllib) evaluates FEATURE_SQL and LABEL rules on gold.symbol_features_1m;
the functions here are the reference the tests (and the Spark parity test) compare against.

Status (scaffold for R5): the definitions below are deliberately the same as cg_ml.training.dataset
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
    return None if math.isnan(x) else x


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
    domain: str = (
        "gold"  # rows and events only match inside one domain (gold, or one synthetic run)
    )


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
    band [-ambiguous_before, +ambiguous_after], else 0. Same rule the Spark job applies with a join."""
    ambiguous = False
    for e in events:
        if not _matches(e, symbol, exchange, domain):
            continue
        d = window_start_us - e.announce_ts_us
        if -plan.label_before_min * MINUTE_US <= d <= plan.label_after_min * MINUTE_US:
            return 1
        if -plan.ambiguous_before_min * MINUTE_US <= d <= plan.ambiguous_after_min * MINUTE_US:
            ambiguous = True
    return None if ambiguous else 0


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
    lo, hi = -plan.ambiguous_before_min * MINUTE_US, plan.ambiguous_after_min * MINUTE_US
    hit, matched = set(), set()
    for i, (sym, ex, ws, dom) in enumerate(alerts):
        for e in events:
            if _matches(e, sym, ex, dom) and lo <= ws - e.announce_ts_us <= hi:
                hit.add(e.pump_id)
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
    """Promote the challenger only if it clears the absolute gate and does not lose PR-AUC vs champion."""
    g, reasons = plan.gate, []
    if challenger.get("test_events", 0) < g.get("min_test_events", 1):
        reasons.append(
            f"test_events {challenger.get('test_events', 0):.0f} < {g.get('min_test_events', 1)}"
        )
    if not challenger.get("event_recall", 0) >= g.get("min_event_recall", 0.0):
        reasons.append(
            f"event_recall {challenger.get('event_recall')} < {g.get('min_event_recall')}"
        )
    if challenger.get("false_alerts_per_day", math.inf) > g.get(
        "max_false_alerts_per_day", math.inf
    ):
        reasons.append(
            f"false_alerts_per_day {challenger.get('false_alerts_per_day')} > {g.get('max_false_alerts_per_day')}"
        )
    if champion is not None and "pr_auc" in champion:
        drop = champion["pr_auc"] - challenger.get("pr_auc", 0.0)
        if drop > g.get("max_pr_auc_drop", 0.0):
            reasons.append(f"pr_auc {challenger.get('pr_auc'):.4f} is {drop:.4f} below champion")
    return (not reasons, reasons)
