"""Compact, terminal-watermark windows for bounded detector input."""

from dataclasses import dataclass

from detector.multibranch import MinuteInputs, V2Settings, minute_inputs
from detector.window_data import TradeWindow

# Preserve original types and ordering for OHLC ties, wash stats and first_peak.
# Validation and dedup have already finished. Never buffer the Kafka payload.
FIELDS = (
    "event_ts_us",
    "trade_id",
    "exchange",
    "event_id",
    "price",
    "qty",
    "quote_qty",
    "quote_qty_usd",
    "taker_side",
)


def project_trade(record):
    trade = record.trade
    return (trade["replay_run_id"], trade["symbol"]), tuple(trade.get(k) for k in FIELDS)


@dataclass(frozen=True)
class ReplayMinute:
    rows: tuple[tuple[dict, MinuteInputs | None], ...]


def finish_minute(key, start_us, end_us, elements, computed_at_us, v2: V2Settings | None):
    """Finish one minute inside the timer. Only small feature rows cross the worker boundary."""
    run, symbol = key
    window = TradeWindow(
        symbol=symbol,
        replay_run_id=run,
        window_start_ts_us=start_us,
        window_end_ts_us=end_us,
        trades=tuple(dict(zip(FIELDS, values, strict=True)) for _, values in elements),
        late_exchanges=(),
    )
    rows = tuple(minute_inputs(window, computed_at_us, v2))
    return ReplayMinute(rows)
