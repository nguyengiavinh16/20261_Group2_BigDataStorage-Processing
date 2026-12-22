"""Causal BTC valuation for historical replay only (proposed ADR-0010)."""

from collections.abc import Mapping
from datetime import date, timedelta
from math import isfinite

from cryptoguard_common.reference import USD_QUOTES, native_symbols, symbol_map
from cryptoguard_common.timeutil import US_PER_SECOND, floor_to_window

BTC_POLICY = "btc-previous-closed-1m-v1"
MINUTE_US = 60 * US_PER_SECOND


def rate_symbol(cfg: dict) -> str:
    pair = cfg["replay"]["btc_rate_symbol"]
    names = native_symbols("binance", [pair])
    if len(names) != 1:
        raise ValueError(f"Expected one Binance rate symbol for {pair}")
    info = symbol_map()["binance", names[0]]
    if info.base != "BTC" or info.quote not in USD_QUOTES:
        raise ValueError("Expected a BTC rate in USD or a USD stablecoin")
    return names[0]


def rate_days(days: list[str]) -> list[str]:
    """Include the previous UTC day for the first minute after midnight."""
    dates = {date.fromisoformat(day) for day in days}
    return sorted(d.isoformat() for d in dates | {d - timedelta(days=1) for d in dates})


def btc_notional(quote_qty: float, event_ts_us: int, closes: Mapping[int, float]) -> float | None:
    """Use only the exact previous candle, keyed by its opening time."""
    rate = closes.get(floor_to_window(event_ts_us, 60) - MINUTE_US)
    if rate is None or not isfinite(rate) or rate <= 0:
        return None
    amount = quote_qty * rate
    return amount if isfinite(amount) else None
