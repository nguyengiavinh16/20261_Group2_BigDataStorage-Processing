"""Feature importance & SHAP/heuristic explanation generator for ML pump alerts."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from cg_ml.training.synthetic import FEATURES

try:
    import shap as _shap  # type: ignore[import-not-found]
except Exception:  # pragma: no cover
    _shap = None

_FEATURE_META: dict[str, tuple[str, float, str]] = {
    "volume_z": ("ML_VOLUME_Z", 5.0, "Volume z-score {val:.2f}"),
    "price_change_pct": ("ML_PRICE_CHANGE", 15.0, "Price change {val:+.2f}% in 1m window"),
    "taker_buy_ratio": ("ML_TAKER_BUY_RATIO", 0.75, "Taker buy ratio {val:.2f}"),
    "trade_count": ("ML_TRADE_COUNT", 300.0, "Trade count {val:.0f}/min"),
    "volume_usd": ("ML_VOLUME_USD", 50000.0, "Volume ${val:,.0f} USD"),
    "qty_entropy": ("ML_QTY_ENTROPY", 2.5, "Order size entropy {val:.2f}"),
}


def extract_feature_gains(model: Any) -> dict[str, float]:
    if hasattr(model, "get_booster"):
        try:
            raw = model.get_booster().get_score(importance_type="gain")
            if raw:
                gains = {
                    f: float(raw.get(f, raw.get(f"f{i}", 0.0))) for i, f in enumerate(FEATURES)
                }
                tot = sum(gains.values())
                if tot > 0:
                    return {k: v / tot for k, v in gains.items()}
        except Exception:
            pass
    if hasattr(model, "feature_importances_"):
        arr = np.asarray(model.feature_importances_, dtype=float)
        if len(arr) == len(FEATURES) and float(arr.sum()) > 0:
            norm = arr / float(arr.sum())
            return {f: float(norm[i]) for i, f in enumerate(FEATURES)}
    u = 1.0 / len(FEATURES)
    return {f: u for f in FEATURES}


def explain_prediction(
    model: Any,
    feature_row: dict[str, Any] | pd.Series,
    feature_stats: dict[str, dict[str, float]] | None = None,
    feature_gains: dict[str, float] | None = None,
    top_k: int = 3,
    force_heuristic: bool = False,
) -> list[dict[str, Any]]:
    values = {f: float(feature_row.get(f, 0.0) or 0.0) for f in FEATURES}
    row_df = pd.DataFrame([values], columns=FEATURES)
    contributions: dict[str, float] | None = None

    if not force_heuristic and _shap is not None:
        try:
            sv = _shap.TreeExplainer(model).shap_values(row_df[FEATURES])
            arr = np.asarray(sv)
            vec = arr[0, :, 1] if arr.ndim == 3 else (arr[0] if arr.ndim == 2 else arr.reshape(-1))
            contributions = {FEATURES[i]: abs(float(vec[i])) for i in range(len(FEATURES))}
        except Exception:
            contributions = None

    if contributions is None:
        gains = feature_gains or extract_feature_gains(model)
        contributions = {}
        for f in FEATURES:
            st = (feature_stats or {}).get(f, {"mean": 0.0, "std": 1.0})
            z_dev = abs(values[f] - float(st.get("mean", 0.0))) / max(float(st.get("std", 1.0)), 1e-6)
            contributions[f] = (float(gains.get(f, 1.0 / len(FEATURES))) + 0.05) * z_dev

    ranked = sorted(FEATURES, key=lambda f: contributions.get(f, 0.0), reverse=True)[: max(1, top_k)]
    reasons: list[dict[str, Any]] = []
    for f in ranked:
        code, thresh, tmpl = _FEATURE_META[f]
        reasons.append(
            {
                "code": code,
                "value": round(values[f], 4),
                "threshold": thresh,
                "description": tmpl.format(val=values[f]),
            }
        )
    return reasons
