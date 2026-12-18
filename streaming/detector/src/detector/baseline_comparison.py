"""DET-03: compare three causal baseline policies on cached DET-01 trades."""

import argparse
import json
from collections import Counter
from dataclasses import asdict
from datetime import datetime
from pathlib import Path

from cg_ml.evaluation.metrics import PumpEvent, evaluate
from cryptoguard_common.config import load_config
from cryptoguard_common.timeutil import US_PER_SECOND, UTC
from detector.baseline import BaselineSettings
from detector.historical_data import (
    ReplayEvent,
    baseline_snapshots,
    check_budget,
    event_catalog,
    load_historical_data,
)
from detector.offline_replay import replay_records


def _utc(start: int) -> datetime:
    return datetime.fromtimestamp(start // US_PER_SECOND, tz=UTC)


def policies(event: ReplayEvent, data: dict) -> dict:
    return {
        "populated": data["snapshots"],
        "zero_fill": baseline_snapshots(data["baseline_trades"], event, include_empty=True),
        "ema_only": {},
    }


def _summary(event, snapshots, rows, alerts, label, rule):
    # Count Binance and ALL for parity, but score detections only once.
    venue_alerts = [a["record"] for a in alerts if a["record"]["exchange"] == "binance"]
    metrics = evaluate(venue_alerts, [label], days_covered=2)
    pumps = [a for a in venue_alerts if a["alert_type"] == "PUMP_SUSPECTED"]
    at_label = rows.get((label.start_ts_us, "binance"))
    feature = at_label["record"] if at_label else {}
    scores = (r["record"]["volume_z"] for (_, ex), r in rows.items() if ex == "binance")
    snapshot = snapshots.get(f"baseline:{event.symbol}:binance:{_utc(label.start_ts_us).hour}")
    return {
        "sources": dict(Counter(r["baseline_source"] or "none" for r in rows.values())),
        "lookup": dict(Counter(r["lookup"] for r in rows.values())),
        "label_snapshot": snapshot,
        "label_source": at_label["baseline_source"] if at_label else None,
        "label_mean_usd": feature.get("baseline_volume_usd"),
        "label_z": feature.get("volume_z"),
        "z_hits_binance": sum(z is not None and z >= rule["volume_z_min"] for z in scores),
        "alerts_binance": len(venue_alerts),
        "pumps_binance": len(pumps),
        "control_pumps": sum(
            _utc(a["window_start_ts_us"]).date() == event.control_day for a in pumps
        ),
        "detected": bool(metrics.detected_events),
        "delay_s": metrics.median_delay_s,
    }


def compare_event(event: ReplayEvent, data: dict, detector: dict) -> dict:
    if not event.baseline_day < event.control_day < event.event_day:
        raise ValueError("Expected a separate prior baseline day")
    label = PumpEvent(event.base, event.symbol, "binance", data["label_ts_us"])
    windows, summaries = {}, {}
    for name, snapshots in policies(event, data).items():
        records = replay_records(
            data | {"snapshots": snapshots}, detector, f"det03-{event.base}-{name}"
        )
        rows = {
            (item["record"]["window_start_ts_us"], item["record"]["exchange"]): item
            for item in records["features"]
        }
        if not rows or len(rows) != len(records["features"]):
            raise ValueError("Missing or duplicate windows")
        if windows and rows.keys() != windows["populated"].keys():
            raise ValueError("Different windows across baseline policies")
        windows[name] = rows
        summaries[name] = _summary(
            event, snapshots, rows, records["alerts"], label, detector["pump_rule"]
        )

    # Track exactly the same keys across all policies, including both venues.
    sparse = [key for key, row in windows["populated"].items() if row["lookup"] == "missing"]
    at_label = windows["populated"].get((label.start_ts_us, "binance"))
    return {
        "symbol": event.symbol,
        "days": [str(day) for day in event.days],
        "trades": len(data["trades"]),
        "windows": len(windows["populated"]),
        "label_ts_us": label.start_ts_us,
        "label_features": {
            field: at_label["record"][field] if at_label else None
            for field in ("trade_count", "price_change_pct", "taker_buy_ratio", "volume_usd")
        },
        "policies": summaries,
        "missing_by_utc_hour": dict(sorted(Counter(_utc(ts).hour for ts, _ in sparse).items())),
        "missing_cohort": {
            name: dict(Counter(rows[k]["baseline_source"] or "none" for k in sparse))
            for name, rows in windows.items()
        },
        "sources": data["sources"],
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache-dir", type=Path, default=Path.home() / ".cache" / "cg-historical")
    args = parser.parse_args(argv)
    config = load_config("local")
    detector, budget = config["detector"], config["data_budget"]
    catalog = event_catalog()
    events = [catalog["GVT"], catalog["GTO"]]
    check_budget(events, budget)
    results = []
    for event in events:
        data = load_historical_data(args.cache_dir, budget, event, cache_only=True)
        results.append(compare_event(event, data, detector))
    report = {
        "baseline": asdict(BaselineSettings(**detector.get("baseline", {}))),
        "pump_rule": detector["pump_rule"],
        "dump_rule": detector["dump_rule"],
        "events": results,
    }
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
