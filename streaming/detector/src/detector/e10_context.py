"""Optional E-10 confirmations on closed minutes. No public feature is rewritten."""

from dataclasses import replace

from detector.baseline import ScoredFeature
from detector.rolling import MINUTE_US, side_volumes
from detector.rules import RuleHit, evaluate_pump


def first_peak(rows, high: float) -> tuple[int, float | None]:
    """Match window_features ordering, stopping at the first trade at the high."""
    ordered = sorted(rows, key=lambda t: (t["event_ts_us"], str(t["trade_id"])))
    count = next(i for i, t in enumerate(ordered, 1) if float(t["price"]) == high)
    buy, known = side_volumes(ordered[:count])
    return count, buy / known if known else None


def context_pump(
    scored: ScoredFeature,
    rule: dict,
    *,
    peak: tuple[int, float | None] | None,
    peak_gate: float,
    history: list[dict] | None,
) -> RuleHit | None:
    """Try the first high, then a volume shock confirmed in the next minute."""
    f = scored.feature
    if (
        not f["is_complete"]
        or not scored.baseline_source
        or f["volume_usd"] is None
        or f.get("volume_z") is None
        or f["open"] <= 0
    ):
        return None

    def hit_for(values, gates, descriptions):
        hit = evaluate_pump(values, gates)
        if hit is None:
            return None
        reasons = [r | {"description": descriptions[r["code"]]} for r in hit.reasons]
        return replace(hit, reasons=reasons, baseline_source=scored.baseline_source)

    if peak is not None:
        count, ratio = peak
        hit = hit_for(
            f
            | {
                "price_change_pct": (f["high"] - f["open"]) / f["open"] * 100,
                "trade_count": count,
                "taker_buy_ratio": ratio,
            },
            rule | {"price_change_pct_min": max(peak_gate, rule["price_change_pct_min"])},
            {
                "VOLUME_Z_HIGH": "Full minute volume z-score",
                "PRICE_SPIKE": "First high versus minute open (%)",
                "TAKER_BUY_DOMINANT": f"Through first high ({count} trades)",
            },
        )
        if hit:
            return hit

    if not history or f["volume_z"] < 0 or f["close"] <= f["open"]:
        return None
    start = f["window_start_ts_us"] - MINUTE_US
    prev = next((r for r in reversed(history) if r["window_start_ts_us"] == start), None)
    if (
        not prev
        or not prev["is_complete"]
        or prev.get("volume_z") is None
        or prev.get("baseline_source") != scored.baseline_source
        or prev["open"] <= 0
        or prev["trade_count"] < rule["min_trades"]
        or not prev["known"]
        or prev["buy"] / prev["known"] < rule["taker_buy_ratio_min"]
    ):
        return None
    return hit_for(
        f
        | {
            "volume_z": prev["volume_z"],
            "price_change_pct": (f["close"] - prev["open"]) / prev["open"] * 100,
        },
        rule,
        {
            "VOLUME_Z_HIGH": "Previous minute volume z-score",
            "PRICE_SPIKE": "Current close versus previous minute open (%)",
            "TAKER_BUY_DOMINANT": f"Current minute, prior ratio {prev['buy'] / prev['known']:.4f}",
        },
    )
