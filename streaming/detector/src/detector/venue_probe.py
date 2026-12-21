"""Synthetic DET-09/10 comparison using the offline one-minute pipeline."""

import json

from cryptoguard_common.config import load_config
from cryptoguard_common.timeutil import US_PER_SECOND, iso_to_us
from detector.offline_replay import replay_alerts, replay_features


def _prints(venue, prices, *, qty=1, alternating=False):
    # Synthetic fixtures use the same pair and UTC minute, never a real venue feed.
    start = iso_to_us("2020-01-02T00:00:00Z")
    native = "BTCUSDT" if venue == "binance" else "BTC-USDT"
    rows = []
    for i, price in enumerate(prices):
        sell = i % 2 == 1 if alternating else i % 5 == 0
        rows.append(
            {
                "schema_version": "1.0",
                "event_id": f"{venue}:{native}:{i}",
                "exchange": venue,
                "symbol": "BTC-USDT",
                "base": "BTC",
                "quote": "USDT",
                "native_symbol": native,
                "trade_id": str(i),
                "price": price,
                "qty": qty,
                "quote_qty": price * qty,
                "quote_qty_usd": price * qty,
                "taker_side": "sell" if sell else "buy",
                "event_ts_us": start + i * US_PER_SECOND,
            }
        )
    return rows


def compare(detector: dict) -> dict:
    flags = detector.get("v2", {}) | {"cross": True, "wash": True, "wallet": False, "model": False}
    enabled = detector | {"pipeline": "v2", "v2": flags}
    disabled = enabled | {"v2": flags | {"cross": False, "wash": False}}
    snapshots = {
        "baseline:BTC-USDT:binance:0": {
            "as_of_date": "2020-01-01",
            "mean_volume_usd": 1000,
            "std_volume_usd": 200,
            "n_windows": 20,
        }
    }
    rise = [100] * 10 + [120] * 10
    flat = [100] * 20
    target = _prints("binance", rise)
    quiet = _prints("okx", flat, qty=0.5)
    moving = _prints("kraken", rise)
    scenarios = {
        "two_venues": target + quiet,
        "thin_peer": target + quiet[:1],
        "minority": target + quiet + moving + _prints("coinbase", rise),
        "majority": target + quiet + moving + _prints("coinbase", flat, qty=0.5),
        "alternating": _prints("binance", flat, alternating=True),
        "directional": _prints("binance", flat),
        "round_trip": _prints("binance", [100, 110] + flat[2:], alternating=True),
    }
    report = {}
    for name, trades in scenarios.items():
        features = replay_features({"trades": trades, "snapshots": snapshots}, enabled, name)
        target_rows = [s for s in features if s.feature["exchange"] == "binance"]
        signals = []
        control = replay_alerts(target_rows, disabled)
        alerts = replay_alerts(
            target_rows, enabled, observe=lambda _, d, out=signals: out.extend(d.signals)
        )
        report[name] = {
            "control_risk": control[0]["risk_score"] if control else None,
            "risk": alerts[0]["risk_score"] if alerts else None,
            "alerts": len(alerts),
            "signals": {
                s.branch: s.score if s.eligible else None
                for s in signals
                if s.branch in {"cross", "wash"}
            },
            "stats": target_rows[0].minute.wash,
        }
    return report


if __name__ == "__main__":
    print(json.dumps(compare(load_config("local")["detector"]), indent=2, allow_nan=False))
