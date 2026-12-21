"""Evidence checks for the proposed BTC replay cohort. Never used by strict USD or Gold."""

from datetime import date
from math import isclose, isfinite

from cg_ml.evaluation.events import EventSet, Rejected, pick_control_days, select_events
from cryptoguard_common.contracts import replay_topic, validate
from cryptoguard_common.reference import symbol_map
from cryptoguard_common.replay_fx import BTC_POLICY, MINUTE_US
from cryptoguard_common.timeutil import us_to_iso


def _day(ts: int) -> date:
    return date.fromisoformat(us_to_iso(ts)[:10])


def verify_windows(
    manifest: dict,
    features: list[dict],
    alerts: list[dict],
    *,
    run_id: str,
    native_rate: str,
    days_covered: float,
) -> dict[str, set[int]]:
    """Reconcile the entire run, including control days, independently of detector hits."""
    required = {
        "run_id": run_id,
        "usd_policy": BTC_POLICY,
        "rate_symbol": native_rate,
        "topic": replay_topic("canonical.trades.v1"),
        "output": "kafka",
        "delivery_errors": 0,
        "missing_rates": 0,
        "skipped_bad_rows": 0,
        "from_ts_us": None,
        "to_ts_us": None,
    }
    for name, value in required.items():
        if name not in manifest or manifest[name] != value:
            raise ValueError(f"Invalid BTC replay manifest field: {name}")
    symbols = set()
    for native in manifest["symbols"]:
        info = symbol_map().get(("binance", native))
        if not info or info.quote != "BTC":
            raise ValueError(f"Unmapped BTC pair: {native}")
        symbols.add(info.symbol)
    dates = {date.fromisoformat(d) for d in manifest["dates"]}
    if not dates or not symbols or len(dates) * len(symbols) != days_covered:
        raise ValueError("days_covered must match replayed symbol-days")
    expected = {
        (s, int(ts)): values
        for s, rows in manifest["windows"].items()
        for ts, values in rows.items()
    }
    if {(s, _day(t)) for s, t in expected} != {(s, d) for s in symbols for d in dates}:
        raise ValueError("Missing or unexpected symbol-day in BTC replay")
    if sum(w["trade_count"] for w in expected.values()) != manifest["count"]:
        raise ValueError("Inconsistent trade count in BTC replay")
    covered = {s: set() for s in symbols}
    seen_features = set()
    for feature in features:
        validate(feature, "symbol_features_1m.v1")
        if feature.get("replay_run_id") != run_id:
            raise ValueError("Feature replay_run_id mismatch")
        symbol, start = feature["symbol"], feature["window_start_ts_us"]
        key = (symbol, feature["exchange"], start)
        if key in seen_features:
            raise ValueError("Duplicate BTC replay feature")
        seen_features.add(key)
        window = expected.get((symbol, start))
        usd = feature["volume_usd"]
        if (
            not window
            or feature["exchange"] not in {"binance", "ALL"}
            or feature["window_seconds"] != 60
            or start % MINUTE_US
            or feature["window_end_ts_us"] != start + MINUTE_US
            or not feature["is_complete"]
            or feature["trade_count"] <= 0
            or feature["trade_count"] != window["trade_count"]
            or usd is None
            or not isfinite(usd)
            or usd <= 0
            or not isclose(usd, window["volume_usd"], rel_tol=1e-9)
        ):
            raise ValueError(f"Invalid BTC replay feature for {symbol} at {start}")
        if feature["exchange"] == "binance":
            covered[symbol].add(start)
    if sum(map(len, covered.values())) != len(expected):
        raise ValueError("Incomplete Binance feature coverage")
    seen = set()
    for alert in alerts:
        validate(alert, "alert.v1")
        if (
            alert.get("replay_run_id") != run_id
            or alert["exchange"] not in {"binance", "ALL"}
            or (alert["symbol"], alert["window_start_ts_us"]) not in expected
            or alert["alert_id"] in seen
        ):
            raise ValueError("Duplicate or unrelated BTC replay alert")
        seen.add(alert["alert_id"])
    return covered


def covered_events(
    rows: list[dict], covered: dict[str, set[int]], *, before_minutes: int, after_minutes: int
) -> tuple[EventSet, dict[str, list[str]]]:
    """Keep only events with a matching pair, venue, day and observed USD minute."""
    eligible, rejected = [], []
    for row in rows:
        symbol = row["symbol"].strip().upper()
        ts = int(row["start_ts_us"])
        starts = covered.get(symbol, set())
        lo, hi = ts - before_minutes * MINUTE_US, ts + after_minutes * MINUTE_US
        if (
            row["exchange"].strip().lower() != "binance"
            or row["quote"].strip().upper() != "BTC"
            or not symbol.endswith("-BTC")
            or not any(lo <= start <= hi for start in starts)
            or not {_day(lo), _day(hi)} <= {_day(start) for start in starts}
        ):
            rejected.append(Rejected(row["event_id"], "outside_verified_btc_replay"))
            continue
        eligible.append(row)
    selected = select_events(eligible, usd_symbols=frozenset(covered))
    if not selected.events:
        raise ValueError("No verified BTC events in this replay")
    controls = {}
    for symbol, starts in covered.items():
        n = sum(e.symbol == symbol for e in selected.events)
        if not n:
            raise ValueError(f"No verified events for {symbol}")
        labels = [
            _day(int(r["start_ts_us"])) for r in rows if r["symbol"].strip().upper() == symbol
        ]
        days = pick_control_days(sorted({_day(t) for t in starts}), labels, n)
        controls[symbol] = [d.isoformat() for d in days]
    return EventSet(selected.events, selected.rejected + rejected), controls
