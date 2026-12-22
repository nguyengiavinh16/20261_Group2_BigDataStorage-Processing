"""Compare DET-05 thresholds using only the cached DET-01 archives."""

import argparse
import json
import math
from collections import Counter
from dataclasses import asdict
from pathlib import Path

import yaml

from cg_ml.evaluation.metrics import PumpEvent, evaluate
from cryptoguard_common.config import load_config
from cryptoguard_common.timeutil import us_to_iso
from detector.baseline import BaselineSettings
from detector.historical_data import (
    MINUTE_US,
    check_budget,
    event_catalog,
    load_historical_data,
)
from detector.offline_replay import replay_alerts, replay_features

TRIALS = Path(__file__).resolve().parents[2] / "demo" / "thresholds.yaml"


def trial_configs(detector: dict) -> dict[str, dict]:
    """Keep A and the configured dump as controls. Never mutate the active profile."""
    plan = yaml.safe_load(TRIALS.read_text(encoding="utf-8"))
    base = detector["pump_rule"]
    pumps = {"A": base.copy()}
    for name, entry in plan["pump"].items():
        if entry.get("parent") not in pumps:
            raise ValueError(f"{name}: unknown pump parent")
        parent = pumps[entry["parent"]]
        changes = {k: v for k, v in entry.items() if k != "parent"}
        if (
            name in pumps
            or len(changes) != 1
            or not changes.keys() <= {"price_change_pct_min", "taker_buy_ratio_min"}
            or changes.items() <= parent.items()
        ):
            raise ValueError(f"{name}: change exactly one pump threshold per step")
        pumps[name] = parent | changes | {"version": f"{base['version']}-det05-{name}"}

    original = detector["dump_rule"]
    default = original["price_change_pct_max"]
    limits = [default, *plan["dump_alternatives_pct"]]
    if len(set(limits)) != len(limits):
        raise ValueError("Dump thresholds must be distinct")
    trials = {}
    for name, pump in pumps.items():
        price, ratio = pump["price_change_pct_min"], pump["taker_buy_ratio_min"]
        if not (0 < price < math.inf and 0 <= ratio <= 1 and 0 < pump["volume_z_min"] < math.inf):
            raise ValueError(f"{name}: invalid pump thresholds")
        for limit in limits:
            if not -math.inf < limit < 0:
                raise ValueError("Dump threshold must be finite and negative")
            dump = original.copy()
            if limit != default:
                dump.update(
                    price_change_pct_max=limit, version=f"{original['version']}-det05{limit:g}"
                )
            trials[f"{name}{limit:g}"] = detector | {"pump_rule": pump.copy(), "dump_rule": dump}
    return trials


def _decision(alert: dict, label: PumpEvent) -> dict:
    """Stable evidence for comparison. Full Kafka alerts retain their UUIDs separately."""
    return {
        "type": alert["alert_type"],
        "case_id": alert["case_id"],
        "window_utc": us_to_iso(alert["window_start_ts_us"]),
        "minutes_from_label": (alert["window_start_ts_us"] - label.start_ts_us) / MINUTE_US,
        "price_change_pct": alert["evidence"]["price_change_pct"],
        "risk": alert["risk_score"],
        "severity": alert["severity"],
        "rule": alert["rule_version"],
        "reasons": [r["code"] for r in alert["reasons"]],
    }


def score_trial(alerts: list[dict], labels: list[PumpEvent], controls: dict[str, str]) -> dict:
    """Score one venue. Count each event once and keep control-day alerts separate."""
    venue = [a for a in alerts if a["exchange"] == "binance"]
    days = set(controls.values()) | {us_to_iso(ev.start_ts_us)[:10] for ev in labels}
    result = evaluate(venue, labels, days_covered=len(days))
    events = {}
    for label in labels:
        rows = [a for a in venue if a["symbol"] == label.symbol]
        events[label.symbol] = {
            "delay_s": result.delays_s.get(label.event_id),
            "control_pumps": sum(
                a["alert_type"] == "PUMP_SUSPECTED"
                and us_to_iso(a["window_start_ts_us"])[:10] == controls[label.symbol]
                for a in rows
            ),
            "alerts": [_decision(a, label) for a in rows],
        }
    return {
        "pumps": result.n_alerts,
        "unmatched_pumps": result.n_alerts - round(result.n_alerts * result.precision),
        "false_alerts_per_day": result.false_alerts_per_day,
        "dumps": sum(a["alert_type"] == "DUMP_PHASE" for a in venue),
        "detected_events": result.detected_events,
        "n_events": result.n_events,
        "recall": result.recall,
        "precision": result.precision if result.n_alerts else None,
        "median_delay_s": result.median_delay_s,
        "control_pumps": sum(ev["control_pumps"] for ev in events.values()),
        "events": events,
    }


def compare_thresholds(cache: Path, config: dict) -> dict:
    detector, budget = config["detector"], config["data_budget"]
    catalog = event_catalog()
    events = [catalog["GVT"], catalog["GTO"]]
    check_budget(events, budget)
    features, labels, inputs, controls = [], [], {}, {}
    for event in events:
        data = load_historical_data(cache, budget, event, cache_only=True)
        # GVT has two adjacent announcements. Use the first, as in DET-01.
        label = PumpEvent(event.base, event.symbol, "binance", data["label_ts_us"])
        labels.append(label)
        controls[event.symbol] = str(event.control_day)
        history = replay_features(data, detector, f"det05-{event.base}")
        keys = {(r.feature["window_start_ts_us"], r.feature["exchange"]) for r in history}
        if not history or len(keys) != len(history):
            raise ValueError(f"{event.symbol}: empty or duplicated feature windows")
        at_label = next(
            (
                r.feature
                for r in history
                if r.feature["exchange"] == label.exchange
                and r.feature["window_start_ts_us"] == label.start_ts_us
            ),
            {},
        )
        inputs[event.symbol] = {
            "baseline_day": str(event.baseline_day),
            "control_day": str(event.control_day),
            "label_utc": us_to_iso(label.start_ts_us),
            "announcements_utc": data["label_times"],
            "archive_trades": data["trade_counts"],
            "replayed_trades": len(data["trades"]),
            "features": len(history),
            "baseline_sources": dict(Counter(r.baseline_source or "none" for r in history)),
            "at_label": {
                k: at_label.get(k)
                for k in ("volume_z", "price_change_pct", "taker_buy_ratio", "trade_count")
            },
            "sources": data["sources"],
        }
        features.extend(history)

    results = {}
    for name, trial in trial_configs(detector).items():
        alerts = replay_alerts(features, trial)
        results[name] = {
            "pump_rule": trial["pump_rule"],
            "dump_rule": trial["dump_rule"],
            **score_trial(alerts, labels, controls),
        }
    return {
        "scope": "calibration only",
        "exchange": "binance",
        "baseline": asdict(BaselineSettings(**detector.get("baseline", {}))),
        "case_merge_minutes": detector["case_merge_minutes"],
        "inputs": inputs,
        "trials": results,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache-dir", type=Path, default=Path.home() / ".cache" / "cg-historical")
    args = parser.parse_args(argv)
    result = compare_thresholds(args.cache_dir, load_config("local"))
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
