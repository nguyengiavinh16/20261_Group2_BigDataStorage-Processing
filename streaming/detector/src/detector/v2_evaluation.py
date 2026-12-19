"""Compare fixed variants on separate, budget-checked regression and holdout cohorts."""

import argparse
import json
from collections import Counter
from dataclasses import asdict
from pathlib import Path

from cg_ml.evaluation.metrics import PumpEvent
from cryptoguard_common.config import load_config
from detector.demo import equivalence_key
from detector.historical_data import CATALOG, check_budget, event_catalog, load_historical_data
from detector.metrics import decision_outcome
from detector.multibranch import v2_settings
from detector.offline_replay import replay_alerts, replay_features
from detector.rule_calibration import score_trial, trial_configs


def _variants(detector: dict) -> dict[str, dict]:
    trials = trial_configs(detector | {"pipeline": "v1"})
    candidates = {"A-10": trials["A-10"], "E-10": trials["E-10"]}
    for name, switches in {
        "primary": (),
        "adaptive": ("adaptive",),
        "cross": ("cross",),
        "wash": ("wash",),
        "combined": ("adaptive", "cross", "wash"),
    }.items():
        flags = {
            branch: branch in switches
            for branch in ("adaptive", "cross", "wash", "wallet", "model")
        }
        candidates[name] = detector | {
            "pipeline": "v2",
            "v2": detector.get("v2", {}) | flags | {"preset": "standard"},
        }
    candidates["v2-e10"] = candidates["combined"] | {
        "v2": candidates["combined"]["v2"] | {"preset": "e10"}
    }
    return candidates


def _run_trial(features, config):
    outcomes, hits, available = Counter(), Counter(), Counter()

    def observe(feature, decision):
        outcomes[decision_outcome(feature, decision.hit is not None)] += 1
        if decision.context and decision.context["is_complete"]:
            available["complete_5m"] += 1
        for signal in decision.signals:
            if signal.eligible:
                available[signal.branch] += 1
            if signal.score:
                hits[signal.branch] += 1

    alerts = replay_alerts(features, config, observe=observe)
    return alerts, {"outcomes": dict(outcomes), "available": dict(available), "hits": dict(hits)}


def _business_rows(rows):
    return equivalence_key([{"record": s.feature} for s in rows])


def select_events(holdout: bool, cohort: str | None):
    if cohort is not None:
        if holdout or cohort not in ("new1", "new2", "new3"):
            raise ValueError("choose exactly one cohort")
        catalog = event_catalog(CATALOG.with_name("independent.csv"))
        events = [e for e in catalog.values() if e.role == cohort]
        if len(events) != 2:
            raise ValueError("expected two independent events")
        return events
    catalog = event_catalog()
    return [catalog["DNT"]] if holdout else [catalog["GVT"], catalog["GTO"]]


def compare(
    cache: Path, cfg: dict, *, holdout: bool, cohort: str | None = None, download: bool = False
) -> dict:
    events = select_events(holdout, cohort)
    check_budget(events, cfg["data_budget"])
    trials = _variants(cfg["detector"])
    labels, controls, inputs, features = [], {}, {}, []
    for event in events:
        data = load_historical_data(cache, cfg["data_budget"], event, cache_only=not download)
        labels.append(PumpEvent(event.base, event.symbol, "binance", data["label_ts_us"]))
        controls[event.symbol] = str(event.control_day)
        run = f"v2-{event.base}"
        scored = replay_features(data, trials["combined"], run)
        # V1 does not request optional projections. Every published field must agree.
        reference = replay_features(data, trials["A-10"], run)

        if not scored or _business_rows(reference) != _business_rows(scored):
            raise ValueError(f"{event.symbol}: changed feature coverage or values")
        at_label = next(
            (
                s.feature
                for s in scored
                if s.feature["exchange"] == "binance"
                and s.feature["window_start_ts_us"] == data["label_ts_us"]
            ),
            {},
        )
        inputs[event.symbol] = {
            "at_label": {
                k: at_label.get(k)
                for k in ("price_change_pct", "volume_z", "trade_count", "taker_buy_ratio")
            },
            "days": [str(d) for d in event.days],
            "trades": len(data["trades"]),
            "features": len(scored),
            "eligible_z": sum(s.feature["volume_z"] is not None for s in scored),
            "labels": data["label_times"],
            "sources": data["sources"],
        }
        if event.base == "GTO":
            missing = data | {"trades": [t | {"quote_qty_usd": None} for t in data["trades"]]}
            negative = replay_features(missing, trials["combined"], run + "-no-usd")
            if replay_alerts(negative, trials["combined"]) or any(
                s.feature["volume_z"] is not None for s in negative
            ):
                raise ValueError("unpriced GTO must be unscorable")
            inputs[event.symbol]["negative_missing_usd"] = len(negative)
        features.extend(scored)

    results = {}
    for name, config in trials.items():
        alerts, metrics = _run_trial(features, config)
        keys = {
            (a["replay_run_id"], a["symbol"], a["exchange"], a["window_start_ts_us"])
            for a in alerts
        }
        if len(keys) != len(alerts):
            raise ValueError(f"{name}: duplicate decision")
        comparable = equivalence_key([{"record": a} for a in alerts])
        if name == "A-10":
            reference_alerts = comparable
        if name == "primary" and comparable != reference_alerts:
            raise ValueError("V2 primary diverged from A-10")
        results[name] = {
            "all_alerts": len(alerts),
            **metrics,
            **score_trial(alerts, labels, controls),
        }
    return {
        "scope": cohort or ("DNT holdout" if holdout else "GVT/GTO regression"),
        "inputs": inputs,
        "settings": asdict(v2_settings(trials["combined"])),
        "e10_settings": asdict(v2_settings(trials["v2-e10"])),
        "rules": {
            name: {rule: trials[name][rule] for rule in ("pump_rule", "dump_rule")}
            for name in ("A-10", "E-10")
        },
        "trials": results,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache-dir", type=Path, required=True)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--holdout", action="store_true")
    group.add_argument("--cohort", choices=("new1", "new2", "new3"))
    parser.add_argument(
        "--download",
        action="store_true",
        help="Fetch only missing checked files for the selected cohort",
    )
    args = parser.parse_args()
    result = compare(
        args.cache_dir,
        load_config("local"),
        holdout=args.holdout,
        cohort=args.cohort,
        download=args.download,
    )
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
