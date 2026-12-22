"""Silver → Gold market features and baselines (BAT-05). Pure Python, called by Spark applyInPandas.

Features: exactly cryptoguard_common.features.window_features per tumbling window (same function as the
streaming detector, so batch and stream agree), for every (symbol, exchange) and the (symbol, "ALL") branch.

Baseline (Redis `baseline:<symbol>:<exchange>:<hour_of_day>`, read by the detector for volume_z):
mean and population std of 1-minute volume_usd per (symbol, exchange, UTC hour of day) over the
`baseline_days` days before `as_of`. A minute without trades counts as 0 USD, but only on days where that
symbol/exchange has data at all (a missing file is not "no trading"). Windows whose USD volume is unknown are
left out. Definition to be reviewed with R3 (DET-03) before tuning thresholds.
"""

import json
import math
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import date, datetime, timedelta, timezone

from cryptoguard_common.features import volume_zscore, window_features
from cryptoguard_common.timeutil import US_PER_SECOND, floor_to_window

ALL_EXCHANGES = "ALL"
BASELINE_WINDOW = 60
BASELINE_TTL_SECONDS = 3 * 24 * 3600  # docs/data-contracts.md §4
MINUTES_PER_HOUR = 60


def utc_date(ts_us: int) -> date:
    return datetime.fromtimestamp(ts_us / US_PER_SECOND, tz=timezone.utc).date()


def hour_of_day(ts_us: int) -> int:
    return datetime.fromtimestamp(ts_us / US_PER_SECOND, tz=timezone.utc).hour


def features_for_trades(
    trades: Iterable[Mapping],
    *,
    symbol: str,
    exchange: str,
    window_seconds: int,
    computed_at_ts_us: int,
) -> list[dict]:
    """One SymbolFeatures1m record per non-empty window (same as the stream emits)."""
    groups: dict[int, list[Mapping]] = defaultdict(list)
    for t in trades:
        groups[floor_to_window(t["event_ts_us"], window_seconds)].append(t)
    return [
        window_features(
            rows,
            symbol=symbol,
            exchange=exchange,
            window_seconds=window_seconds,
            window_start_ts_us=start,
            computed_at_ts_us=computed_at_ts_us,
        )
        for start, rows in sorted(groups.items())
    ]


def baseline_rows(features: Iterable[Mapping], *, as_of: date, baseline_days: int) -> list[dict]:
    """gold.symbol_baseline rows as of `as_of` from 60 s feature records of the previous days."""
    start = as_of - timedelta(days=baseline_days)
    days_with_data: dict[tuple[str, str], set[date]] = defaultdict(set)
    volumes: dict[tuple[str, str, int], list[float]] = defaultdict(list)
    unknown: dict[tuple[str, str, int], int] = defaultdict(int)
    for f in features:
        if f["window_seconds"] != BASELINE_WINDOW:
            continue
        day = utc_date(f["window_start_ts_us"])
        if not start <= day < as_of:
            continue
        key = (f["symbol"], f["exchange"])
        days_with_data[key].add(day)
        slot = (*key, hour_of_day(f["window_start_ts_us"]))
        if f["volume_usd"] is None:
            unknown[slot] += 1
        else:
            volumes[slot].append(float(f["volume_usd"]))

    rows = []
    for (symbol, exchange), days in sorted(days_with_data.items()):
        for hour in range(24):
            slot = (symbol, exchange, hour)
            known = volumes.get(slot, [])
            slots = len(days) * MINUTES_PER_HOUR - unknown.get(slot, 0)
            if slots <= 0:
                continue
            values = known + [0.0] * (slots - len(known))  # minutes without trades
            mean = sum(values) / len(values)
            std = math.sqrt(sum((v - mean) ** 2 for v in values) / len(values))
            rows.append(
                {
                    "symbol": symbol,
                    "exchange": exchange,
                    "hour_of_day": hour,
                    "mean_volume_usd": mean,
                    "std_volume_usd": std,
                    "n_windows": len(values),
                    "baseline_days": baseline_days,
                    "as_of_date": as_of,
                }
            )
    return rows


def apply_baseline(features: Iterable[Mapping], baselines: Iterable[Mapping]) -> list[dict]:
    """Fill baseline_volume_usd and volume_z of 60 s windows (other windows keep None, like the stream)."""
    by_slot = {(b["symbol"], b["exchange"], b["hour_of_day"]): b for b in baselines}
    out = []
    for f in features:
        rec = dict(f)
        b = by_slot.get((f["symbol"], f["exchange"], hour_of_day(f["window_start_ts_us"])))
        if b is not None and f["window_seconds"] == BASELINE_WINDOW:
            rec["baseline_volume_usd"] = b["mean_volume_usd"]
            rec["volume_z"] = volume_zscore(
                f["volume_usd"], b["mean_volume_usd"], b["std_volume_usd"]
            )
        out.append(rec)
    return out


def redis_baseline_key(symbol: str, exchange: str, hour: int) -> str:
    return f"baseline:{symbol}:{exchange}:{hour}"


def redis_baseline_value(row: Mapping) -> str:
    """JSON value of docs/data-contracts.md §4: {mean_volume_usd, std_volume_usd, n_windows, as_of_date}."""
    return json.dumps(
        {
            "mean_volume_usd": row["mean_volume_usd"],
            "std_volume_usd": row["std_volume_usd"],
            "n_windows": row["n_windows"],
            "as_of_date": str(row["as_of_date"]),
        }
    )


# gold.symbol_features_1m / gold.symbol_baseline columns (batch/ddl/iceberg_tables.sql), minus derived timestamps
FEATURE_COLUMNS = (
    "symbol",
    "exchange",
    "window_seconds",
    "window_start_ts_us",
    "window_end_ts_us",
    "trade_count",
    "volume_base",
    "volume_usd",
    "open",
    "high",
    "low",
    "close",
    "vwap",
    "price_change_pct",
    "taker_buy_ratio",
    "volume_z",
    "baseline_volume_usd",
    "is_complete",
    "computed_at_ts_us",
    "source",  # Gold only, not in the symbol_features_1m.v1 contract: window_sources()
)
BASELINE_COLUMNS = (
    "symbol",
    "exchange",
    "hour_of_day",
    "mean_volume_usd",
    "std_volume_usd",
    "n_windows",
    "baseline_days",
    "as_of_date",
)


def symbol_features(
    trades: Iterable[Mapping], *, symbol: str, window_seconds: int, computed_at_ts_us: int
) -> list[dict]:
    """Features of one symbol per exchange plus the cross-exchange "ALL" branch (detector step 2)."""
    rows = list(trades)
    by_exchange: dict[str, list[Mapping]] = defaultdict(list)
    for t in rows:
        by_exchange[t["exchange"]].append(t)
    out = []
    for exchange, ex_rows in sorted(by_exchange.items()):
        out += features_for_trades(
            ex_rows,
            symbol=symbol,
            exchange=exchange,
            window_seconds=window_seconds,
            computed_at_ts_us=computed_at_ts_us,
        )
    out += features_for_trades(
        rows,
        symbol=symbol,
        exchange=ALL_EXCHANGES,
        window_seconds=window_seconds,
        computed_at_ts_us=computed_at_ts_us,
    )
    return out


def window_sources(trades: Iterable[Mapping], *, window_seconds: int) -> dict[tuple, str | None]:
    """{(exchange | "ALL", window_start_ts_us): source}: 'binance_vision' if any trade of the window comes from the
    published file (which then covers all of it), else 'live'."""
    out: dict[tuple, str | None] = {}
    for t in trades:
        start = floor_to_window(t["event_ts_us"], window_seconds)
        for key in ((t["exchange"], start), (ALL_EXCHANGES, start)):
            if out.get(key) != "binance_vision":
                out[key] = t["source"]
    return out


def features_with_baselines(
    features: Iterable[Mapping],
    *,
    days: Iterable[date],
    baseline_days: int,
    export_as_of: date | None = None,
) -> tuple[list[dict], list[dict]]:
    """(features of `days` with volume_z, baseline rows) for the features of one (symbol, exchange).

    Each day D uses the baseline as of D (the `baseline_days` before it), like the detector would have live.
    `export_as_of` adds the baseline rows of that date (the one exported to Redis) without features.
    """
    feats = list(features)
    targets = sorted(set(days))
    out_features, out_baselines = [], []
    for day in targets:
        base = baseline_rows(feats, as_of=day, baseline_days=baseline_days)
        out_baselines += base
        todays = [f for f in feats if utc_date(f["window_start_ts_us"]) == day]
        out_features += apply_baseline(todays, base)
    if export_as_of is not None and export_as_of not in targets:
        out_baselines += baseline_rows(feats, as_of=export_as_of, baseline_days=baseline_days)
    return out_features, out_baselines
