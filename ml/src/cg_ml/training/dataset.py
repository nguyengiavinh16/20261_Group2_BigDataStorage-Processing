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


@dataclass(frozen=True)
class Split:
    name: str
    rows: pd.DataFrame
    events: list[PumpEvent]


def time_split(
    df: pd.DataFrame,
    events: list[PumpEvent],
    *,
    val_fraction: float = 0.2,
    test_fraction: float = 0.3,
) -> dict[str, Split]:
    """Chronological train/val/test. Boundaries are UTC midnights before an event day, so an
    event's windows never fall on both sides (up to the 2 min before midnight)."""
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
    return {
        name: Split(
            name,
            df[(ts >= lo) & (ts < hi)],
            [e for e in events if lo + LABEL_BEFORE_US <= e.start_ts_us < hi + LABEL_BEFORE_US],
        )
        for name, (lo, hi) in bounds.items()
    }
