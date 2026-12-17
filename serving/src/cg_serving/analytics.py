"""Read-only O5 aggregates over existing feature windows; no feature recomputation."""

from collections import defaultdict

from cryptoguard_common.timeutil import us_to_iso


def market_summary(rows: list[dict]) -> dict:
    latest = {}
    cells = defaultdict(list)
    for r in rows:
        key = (r["symbol"], r["exchange"])
        if key not in latest or r["window_start_ts_us"] > latest[key]["window_start_ts_us"]:
            latest[key] = r
        if r.get("volume_z") is not None:
            hour = us_to_iso(r["window_start_ts_us"])[:13] + ":00:00Z"
            cells[(r["symbol"], r["exchange"], hour)].append(r["volume_z"])
    top = sorted(
        latest.values(),
        key=lambda r: (r.get("volume_z") is not None, abs(r.get("volume_z") or 0)),
        reverse=True,
    )
    fields = ("symbol", "exchange", "window_start_ts_us", "close", "volume_usd", "volume_z")
    return {
        "top_symbols": [{k: r.get(k) for k in fields} for r in top],
        "volume_z_hourly": [
            {"symbol": s, "exchange": e, "hour": h, "volume_z": sum(v) / len(v), "windows": len(v)}
            for (s, e, h), v in sorted(cells.items())
        ],
        "rows": len(rows),
    }
