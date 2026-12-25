"""Pump model v2 scored from gold.symbol_features_1m (docs/integration/ml-retraining.md, R4 scoring step).

Input: Gold rows of one exchange, 60 s windows, WHOLE UTC days per symbol, including the day before the first day
to score (the model looks back 6 hours). Output: one score per window plus the alerts left after the cooldown.
The detector and its message contract are not involved.

The seven single-minute features are R5's build_features. CONTEXT_FEATURES describe the minutes before: they use
the current and EARLIER windows only, and are NaN while the look-back reaches past the first loaded day. A minute
without a row had no trade, so it counts as zero volume.
shortcut: an incomplete window (is_complete = false) is dropped and so also counts as quiet, fine for the published
binance.vision files, revisit before scoring live data with collector gaps.
"""

import json
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

MINUTE_US = 60_000_000
DAY_US = 86_400_000_000
CONTEXT_FEATURES = (
    "ret_5",
    "ret_15",
    "ret_60",
    "log_vol_vs_60m",
    "log_cnt_vs_60m",
    "log_vol5_vs_base",
    "close_vs_high60",
    "active_60",
    "max_z_prev_60",
    "max_z_prev_360",
    "log_trade_size_vs_60m",
)


def context_features(rows: pd.DataFrame) -> pd.DataFrame:
    """CONTEXT_FEATURES of one symbol's windows, sorted by window_start_ts_us without duplicates."""

    def num(name: str) -> np.ndarray:
        return pd.to_numeric(rows[name], errors="coerce").to_numpy(float)

    ts, n = rows["window_start_ts_us"].to_numpy(), len(rows)
    volume, trades, close = num("volume_usd"), num("trade_count"), num("close")
    baseline, volume_z = num("baseline_volume_usd"), num("volume_z")
    day = ts // DAY_US
    new_run = np.r_[True, np.diff(day) > 1]  # a day that was not loaded breaks the look-back
    loaded_from = np.maximum.accumulate(np.where(new_run, day * DAY_US, 0))
    run_first = np.searchsorted(ts, loaded_from, "left")
    here = np.arange(n)
    sum_volume = np.r_[0, np.nan_to_num(volume).cumsum()]
    sum_trades = np.r_[0, trades.cumsum()]
    unknown = np.r_[0, np.isnan(volume).cumsum()]  # windows without USD volume

    def first(minutes: int) -> np.ndarray:
        """Row of the first window at most `minutes` before each window, inside the loaded days."""
        return np.maximum(np.searchsorted(ts, ts - minutes * MINUTE_US, "left"), run_first)

    def loaded(minutes: int) -> np.ndarray:
        return ts - minutes * MINUTE_US >= loaded_from

    def previous_max(values: np.ndarray, minutes: int) -> np.ndarray:
        series = pd.Series(values, pd.to_datetime(ts, unit="us"))
        out = series.rolling(f"{minutes}min", closed="left").max().to_numpy()
        return np.where(loaded(minutes), out, np.nan)

    out = {}
    for minutes in (5, 15, 60):
        then = np.searchsorted(ts, ts - minutes * MINUTE_US, "right") - 1  # last window by then
        ok = loaded(minutes) & (then >= run_first)
        out[f"ret_{minutes}"] = np.where(ok, (close / close[np.maximum(then, 0)] - 1) * 100, np.nan)

    hour, five = first(60), first(4)
    known = loaded(60) & (unknown[here] == unknown[hour])
    mean_volume = (sum_volume[here] - sum_volume[hour]) / 60
    mean_trades = (sum_trades[here] - sum_trades[hour]) / 60
    with np.errstate(divide="ignore", invalid="ignore"):
        out["log_vol_vs_60m"] = np.where(known, np.log1p(volume) - np.log1p(mean_volume), np.nan)
        out["log_cnt_vs_60m"] = np.where(
            loaded(60), np.log1p(trades) - np.log1p(mean_trades), np.nan
        )
        out["log_vol5_vs_base"] = np.where(
            loaded(4) & (unknown[here + 1] == unknown[five]) & (baseline > 0),
            np.log1p((sum_volume[here + 1] - sum_volume[five]) / (5 * baseline)),
            np.nan,
        )
        out["log_trade_size_vs_60m"] = np.where(
            known & (mean_trades > 0),
            np.log1p(volume / trades) - np.log1p(mean_volume / mean_trades),
            np.nan,
        )
        out["close_vs_high60"] = (close / previous_max(num("high"), 60) - 1) * 100
    out["active_60"] = np.where(loaded(60), (here - hour) / 60, np.nan)
    out["max_z_prev_60"] = previous_max(volume_z, 60)
    out["max_z_prev_360"] = previous_max(volume_z, 360)
    return pd.DataFrame(out, index=rows.index)[list(CONTEXT_FEATURES)].astype("float32")


def cooldown_mask(alerts: pd.DataFrame, minutes: int) -> np.ndarray:
    """True for the alerts to keep: after one, the same symbol stays silent for `minutes`."""
    keep, last = np.zeros(len(alerts), dtype=bool), {}
    ts, symbols = alerts["window_start_ts_us"].to_numpy(), alerts["symbol"].to_numpy()
    for i in np.argsort(ts, kind="stable"):
        if symbols[i] not in last or ts[i] - last[symbols[i]] >= minutes * MINUTE_US:
            keep[i], last[symbols[i]] = True, ts[i]
    return keep


@dataclass(frozen=True)
class PumpModel:
    booster: object
    features: tuple[str, ...]
    threshold: float
    cooldown_minutes: int
    version: str

    @classmethod
    def load(cls, model: Path, report: Path) -> "PumpModel":
        """`model`: XGBoost JSON. `report`: its features, threshold and cooldown_minutes."""
        from xgboost import Booster

        from cg_ml.training.dataset import FEATURE_COLUMNS

        meta = json.loads(report.read_text(encoding="utf-8"))
        features, booster = tuple(meta["features"]), Booster(model_file=str(model))
        if features != (*FEATURE_COLUMNS, *CONTEXT_FEATURES) or booster.feature_names != [
            *features
        ]:
            raise ValueError(f"{model}: trained on other features than this code computes")
        return cls(
            booster, features, float(meta["threshold"]), int(meta["cooldown_minutes"]), model.stem
        )

    def score(self, gold: pd.DataFrame, exchange: str = "binance") -> pd.DataFrame:
        """Gold rows → symbol, exchange, window, score, above_threshold, is_alert (after the cooldown)."""
        from xgboost import DMatrix

        from cg_ml.training.dataset import build_features, prepare

        rows = prepare(gold, exchange)
        if rows.empty:
            raise ValueError(f"no complete 60 s windows for exchange={exchange}")
        context = pd.concat([context_features(g) for _, g in rows.groupby("symbol", sort=False)])
        x = build_features(rows).join(context)[list(self.features)]
        keys = ["symbol", "exchange", "window_start_ts_us", "window_end_ts_us"]
        out = rows[keys].assign(model_version=self.version, score=self.booster.predict(DMatrix(x)))
        out["above_threshold"] = out["score"].to_numpy(float) >= self.threshold
        out["is_alert"] = False
        alerts = out[out["above_threshold"]]
        out.loc[alerts.index[cooldown_mask(alerts, self.cooldown_minutes)], "is_alert"] = True
        return out
