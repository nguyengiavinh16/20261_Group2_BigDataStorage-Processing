"""Internal five-minute context and causal pump thresholds (DET-02/03/05)."""

from collections.abc import Iterable
from math import fsum, isfinite
from statistics import median

from cryptoguard_common.timeutil import US_PER_SECOND
from detector.features import feature_key

MINUTE_US = 60 * US_PER_SECOND
CONTEXT_MINUTES = 5


def side_volumes(trades: Iterable[dict]) -> tuple[float, float]:
    """Keep the numerator and denominator lost in the 1m taker-buy ratio."""
    buys, sells = [], []
    for trade in trades:
        if trade["taker_side"] == "buy":
            buys.append(float(trade["qty"]))
        elif trade["taker_side"] == "sell":
            sells.append(float(trade["qty"]))
    buy = fsum(buys)
    return buy, buy + fsum(sells)


def roll(
    history: list[dict] | None,
    feature: dict,
    volumes: tuple[float, float],
    *,
    history_minutes: int,
    baseline_source: str | None = None,
) -> tuple[list[dict], dict]:
    """Replace a minute in keyed state and summarize [T-5m, T) as of that minute.

    Keep minutes with missing USD in the context, but exclude them from calibration.
    Gaps never shift the left edge or introduce artificial zero-volume observations.
    The returned summary is independent of future state and stays off Kafka.
    """
    if type(history_minutes) is not int or history_minutes < 1:
        raise ValueError("history_minutes must be a positive integer")
    start = feature["window_start_ts_us"]
    end = feature["window_end_ts_us"]
    if end - start != MINUTE_US or start % MINUTE_US:
        raise ValueError("expected a UTC-aligned one-minute feature")
    if history and feature_key(history[-1]) != feature_key(feature):
        raise ValueError("history must be keyed by replay run, symbol and exchange")

    by_start = {row["window_start_ts_us"]: row for row in history or ()}
    eligible = (
        feature["is_complete"]
        and feature["volume_usd"] is not None
        and feature.get("volume_z") is not None
    )
    by_start[start] = {
        "symbol": feature["symbol"],
        "exchange": feature["exchange"],
        "replay_run_id": feature.get("replay_run_id"),
        "window_start_ts_us": start,
        "open": feature["open"],
        "close": feature["close"],
        "trade_count": feature["trade_count"],
        "volume_base": feature["volume_base"],
        "volume_usd": feature["volume_usd"],
        "is_complete": feature["is_complete"],
        "buy": volumes[0],
        "known": volumes[1],
        "sample": feature["price_change_pct"] if eligible else None,
        "volume_z": feature.get("volume_z") if eligible else None,
        "baseline_source": baseline_source,
    }
    latest = max(by_start)
    sample_start = latest - history_minutes * MINUTE_US
    keep_from = min(sample_start, latest - (CONTEXT_MINUTES - 1) * MINUTE_US)
    updated = [
        by_start[t] if t >= sample_start else by_start[t] | {"sample": None}
        for t in sorted(by_start)
        if t >= keep_from
    ]
    left = end - CONTEXT_MINUTES * MINUTE_US
    rows = [by_start[t] for t in range(left, end, MINUTE_US) if t in by_start]
    opening, closing = rows[0]["open"], rows[-1]["close"]
    known = fsum(row["known"] for row in rows)
    usd = [row["volume_usd"] for row in rows]
    return updated, {
        "window_start_ts_us": left,
        "window_end_ts_us": end,
        "observed_minutes": len(rows),
        "is_complete": len(rows) == CONTEXT_MINUTES and all(row["is_complete"] for row in rows),
        "trade_count": sum(row["trade_count"] for row in rows),
        "volume_base": fsum(row["volume_base"] for row in rows),
        "volume_usd": None if None in usd else fsum(usd),
        "open": opening,
        "close": closing,
        "price_change_pct": (closing - opening) / opening * 100,
        "taker_buy_ratio": fsum(row["buy"] for row in rows) / known if known else None,
    }


def adaptive_rule(
    history: list[dict],
    feature: dict,
    pump_rule: dict,
    *,
    min_samples: int,
    mad_factor: float,
    price_floor_pct: float,
    ceiling_pct: float | None = None,
) -> dict:
    """Estimate a bounded price trigger from prior complete, scored 1m returns.

    Pass the updated history from roll(). Disjoint half-open minutes ending at or
    before this minute's start are eligible. Baseline gating remains in the rule.
    """
    ceiling = pump_rule["price_change_pct_min"] if ceiling_pct is None else ceiling_pct
    if type(min_samples) is not int or min_samples < 1:
        raise ValueError("min_samples must be a positive integer")
    if not isfinite(mad_factor) or mad_factor <= 0 or not 0 < price_floor_pct <= ceiling:
        raise ValueError("invalid MAD multiplier or price floor")
    result = pump_rule.copy()
    if not feature["is_complete"] or feature.get("volume_z") is None:
        return result
    samples = [
        row["sample"]
        for row in history
        if row["window_start_ts_us"] < feature["window_start_ts_us"] and row["sample"] is not None
    ]
    if len(samples) < min_samples:
        return result
    center = median(samples)
    mad = median(abs(value - center) for value in samples)
    if mad:
        result["price_change_pct_min"] = min(
            ceiling, max(price_floor_pct, center + mad_factor * mad)
        )
    return result
