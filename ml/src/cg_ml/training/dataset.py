"""Gold features + pump events → labelled, time-split training frame (MLS-08). No I/O.

FEATURE_COLUMNS (names and order) is the model input that MLS-09 / DET-11 must reproduce online.
Every feature comes from ONE SymbolFeatures1m record, so the detector needs no extra state.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from cg_ml.evaluation.metrics import PumpEvent

LABEL_BEFORE_US = 2 * 60_000_000
LABEL_AFTER_US = 10 * 60_000_000
MATCH_BEFORE_US = 10 * 60_000_000
MATCH_AFTER_US = 30 * 60_000_000
DAY_US = 86_400_000_000
FEATURE_COLUMNS = (
    "price_change_pct",
    "volume_z",
    "taker_buy_ratio",
    "log_trade_count",
    "log_volume_ratio",
    "range_pct",
    "close_vs_vwap_pct",
)


def build_features(df: pd.DataFrame) -> pd.DataFrame:
    """FEATURE_COLUMNS as float32; missing inputs stay NaN."""

    def num(name: str) -> pd.Series:
        return pd.to_numeric(df[name], errors="coerce").astype("float64")

    open_, vwap = num("open").where(num("open") > 0), num("vwap").where(num("vwap") > 0)
    baseline = num("baseline_volume_usd").where(num("baseline_volume_usd") > 0)
    out = pd.DataFrame(index=df.index)
    out["price_change_pct"] = num("price_change_pct")
    out["volume_z"] = num("volume_z")
    out["taker_buy_ratio"] = num("taker_buy_ratio")
    out["log_trade_count"] = np.log1p(num("trade_count"))
    out["log_volume_ratio"] = np.log1p(num("volume_usd") / baseline)
    out["range_pct"] = (num("high") - num("low")) / open_ * 100
    out["close_vs_vwap_pct"] = (num("close") - vwap) / vwap * 100
    return out[list(FEATURE_COLUMNS)].astype("float32")


def prepare(df: pd.DataFrame, exchange: str) -> pd.DataFrame:
    """Complete 60 s windows of one exchange, one row per (symbol, window), ordered by time."""
    keep = (
        (df["window_seconds"] == 60) & (df["exchange"] == exchange) & df["is_complete"].astype(bool)
    )
    out = df[keep].drop_duplicates(["symbol", "window_start_ts_us"], keep="last")
    return out.sort_values(["window_start_ts_us", "symbol"]).reset_index(drop=True)


def usd_symbols(df: pd.DataFrame, *, min_fraction: float = 0.9) -> frozenset[str]:
    """Symbols whose windows carry volume_usd (Gold converts BTC/ETH-quoted pairs with minute prices).

    `df` is the output of prepare(). A symbol needs volume_usd on >= min_fraction of its windows.
    """
    if df.empty:
        return frozenset()
    share = df["volume_usd"].notna().groupby(df["symbol"]).mean()
    return frozenset(share[share >= min_fraction].index)


def label_rows(df: pd.DataFrame, events: list[PumpEvent]) -> pd.Series:
    """1 for windows starting in [announce - 2 min, announce + 10 min] of a same-symbol event."""
    y = pd.Series(0, index=df.index, dtype="int8")
    ts = df["window_start_ts_us"]
    for ev in events:
        hit = (df["symbol"] == ev.symbol) & ts.between(
            ev.start_ts_us - LABEL_BEFORE_US, ev.start_ts_us + LABEL_AFTER_US
        )
        y[hit] = 1
    return y


def usable_events(df: pd.DataFrame, events: list[PumpEvent]) -> list[PumpEvent]:
    """Events that have at least one positive window in the data."""
    return [e for e in events if label_rows(df, [e]).any()]


def ambiguous_rows(df: pd.DataFrame, events: list[PumpEvent]) -> pd.Series:
    """Matchable windows outside the narrow positive label must not become negatives."""
    matched = pd.Series(False, index=df.index)
    ts = df["window_start_ts_us"]
    for event in events:
        matched |= (df["symbol"] == event.symbol) & ts.between(
            event.start_ts_us - MATCH_BEFORE_US, event.start_ts_us + MATCH_AFTER_US
        )
    return matched & (label_rows(df, events) == 0)


@dataclass(frozen=True)
class Split:
    name: str
    rows: pd.DataFrame
    events: list[PumpEvent]


@dataclass(frozen=True)
class SingleDayPlan:
    normal_train: Split
    supervised_fit: Split
    diagnostic: Split


def single_day_plan(
    df: pd.DataFrame,
    events: list[PumpEvent],
    *,
    min_normal_rows: int,
    guard_minutes: int,
) -> SingleDayPlan:
    """Keep the pump event intact; no random row split or independent XGBoost test.

    IsolationForest sees only same-symbol, same-UTC-day windows ending before the guard interval.
    XGBoost fits those normals AND the whole diagnostic interval, including pump rows.
    Its diagnostic predictions are explicitly in-sample. All other dates and symbols
    are excluded: the final dataset can contain only the event day.
    """
    days = {e.start_ts_us // DAY_US for e in events}
    if len(days) != 1:
        raise ValueError("single_day_demo needs usable pump events on exactly one UTC day")
    if min_normal_rows < 2 or guard_minutes < 0:
        raise ValueError("min_normal_rows must be >= 2 and guard_minutes must be nonnegative")
    required = {"symbol", "window_start_ts_us", "window_end_ts_us", "volume_z"}
    missing = sorted(required - set(df.columns))
    if missing:
        raise ValueError(f"single_day_demo missing feature columns: {missing}")
    cutoff = min(e.start_ts_us for e in events) - max(LABEL_BEFORE_US, guard_minutes * 60_000_000)
    symbols = {e.symbol for e in events}
    event_day = next(iter(days))
    cohort = df[df["symbol"].isin(symbols) & (df["window_start_ts_us"] // DAY_US == event_day)]
    normal = cohort[(cohort["window_end_ts_us"] <= cutoff) & cohort["volume_z"].notna()]
    if len(normal) < min_normal_rows:
        raise ValueError(
            f"single_day_demo needs >= {min_normal_rows} same-day pre-event normal windows with volume_z; got {len(normal)}"
        )
    diagnostic = cohort[
        (cohort["window_start_ts_us"] >= cutoff)
        & (cohort["window_start_ts_us"] // DAY_US == event_day)
    ]
    y = label_rows(diagnostic, events)
    if y.nunique() != 2:
        raise ValueError(
            "single_day_demo needs both pump and normal windows in the event-day interval"
        )
    fit = pd.concat([normal, diagnostic]).sort_values(["window_start_ts_us", "symbol"])
    return SingleDayPlan(
        Split("normal_train", normal, []),
        Split("supervised_fit", fit, events),
        Split("diagnostic", diagnostic, events),
    )


def time_split(
    df: pd.DataFrame,
    events: list[PumpEvent],
    *,
    val_fraction: float = 0.2,
    test_fraction: float = 0.3,
) -> dict[str, Split]:
    """Chronological train/val/test. Boundaries are UTC midnights before an event day, so an
    event's support is purged from other splits, including events near midnight."""
    days = sorted({e.start_ts_us // DAY_US for e in events})
    if len(days) < 3:
        raise ValueError(f"need pump events on >= 3 different days to split, got {len(days)}")
    n_test = max(1, round(len(days) * test_fraction))
    n_val = max(1, round(len(days) * val_fraction))
    n_test = min(n_test, len(days) - 2)
    n_val = min(n_val, len(days) - n_test - 1)
    val_start = days[-(n_test + n_val)] * DAY_US - LABEL_BEFORE_US
    test_start = days[-n_test] * DAY_US - LABEL_BEFORE_US
    bounds = {
        "train": (-(2**62), val_start),
        "val": (val_start, test_start),
        "test": (test_start, 2**62),
    }
    ts = df["window_start_ts_us"]
    splits = {}
    for name, (lo, hi) in bounds.items():
        selected = [
            e for e in events if lo + LABEL_BEFORE_US <= e.start_ts_us < hi + LABEL_BEFORE_US
        ]
        keep = (ts >= lo) & (ts < hi)
        # Purge the support of other splits' events, including events close to midnight.
        # A row near an event must never become a negative example in a different split.
        for ev in events:
            if ev not in selected:
                keep &= ~(
                    (df["symbol"] == ev.symbol)
                    & ts.between(ev.start_ts_us - 10 * 60_000_000, ev.start_ts_us + 30 * 60_000_000)
                )
        splits[name] = Split(name, df[keep], selected)
    return splits
