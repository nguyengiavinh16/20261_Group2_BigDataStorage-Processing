"""Pure readiness, time isolation and candidate policy. Thresholds are configuration."""

import math

from cg_ml.evaluation.events import select_events
from cg_ml.training import dataset as ds


def exclude_rejected_windows(frame, event_rows, event_set):
    rejected = {r.event_id for r in event_set.rejected}
    keep = frame.window_start_ts_us.notna()
    for event in event_rows:
        if event["event_id"] in rejected:
            start = int(event["start_ts_us"])
            keep &= ~(
                (frame.symbol == event["symbol"])
                & (frame.exchange == event["exchange"])
                & frame.window_start_ts_us.between(
                    start - ds.MATCH_BEFORE_US, start + ds.MATCH_AFTER_US
                )
            )
    return frame[keep]


def purged_time_split(rows, events):
    splits = ds.time_split(rows, events)
    result = {}
    for name, split in splits.items():
        own = {e.event_id for e in split.events}
        other = [e for e in events if e.event_id not in own]
        ts = split.rows.window_start_ts_us
        mask = ts.notna()
        for event in other:
            mask &= ~ts.between(
                event.start_ts_us - ds.MATCH_BEFORE_US, event.start_ts_us + ds.MATCH_AFTER_US
            )
        selected = split.rows[mask]
        result[name] = ds.Split(name, selected, ds.usable_events(selected, split.events))
    return result


def readiness(frame, event_rows, options):
    rows = ds.prepare(frame, "binance")
    reasons = []
    if frame.is_complete.mean() < options["min_complete_fraction"]:
        reasons.append("incomplete_window_fraction")
    if len(rows) < options["min_rows"]:
        reasons.append("too_few_feature_rows")
    for field, threshold, code in (
        ("volume_usd", options["min_usd_fraction"], "usd_volume_coverage"),
        ("volume_z", options["min_baseline_fraction"], "baseline_coverage"),
        ("baseline_volume_usd", options["min_baseline_fraction"], "baseline_volume_coverage"),
    ):
        share = rows[field].notna().groupby(rows.symbol).mean() if len(rows) else []
        if not len(share) or any(share < threshold):
            reasons.append(code)
    event_set = select_events(
        event_rows, usd_symbols=ds.usd_symbols(rows, min_fraction=options["min_usd_fraction"])
    )
    rows = exclude_rejected_windows(rows, event_rows, event_set)
    if len(rows) < options["min_rows"]:
        reasons.append("too_few_labelled_cohort_rows")
    usable = ds.usable_events(rows, event_set.events)
    days = {event.start_ts_us // ds.DAY_US for event in usable}
    splits = None
    if len(days) < options["min_event_days"]:
        reasons.append("too_few_event_days")
    else:
        splits = purged_time_split(rows, usable)
        if len(splits["test"].events) < options["min_test_events"]:
            reasons.append("too_few_test_events")
        for name, split in splits.items():
            labelled = split.rows[~ds.ambiguous_rows(split.rows, split.events)]
            if ds.label_rows(labelled, split.events).nunique() != 2:
                reasons.append(f"{name}_needs_both_classes")
    return reasons, event_set, splits


def candidate_gate(report: dict, champion: dict | None, options: dict) -> dict:
    reasons = []
    candidate = report["results"]["xgboost"]
    if (
        not report["conclusive"]
        or len(report["splits"]["test"]["events"]) < options["min_test_events"]
    ):
        reasons.append("insufficient_test_evidence")
    for metric, direction, threshold in (
        ("recall", "min", options["min_recall"]),
        ("precision", "min", options["min_precision"]),
        ("false_alerts_per_day", "max", options["max_false_alerts_per_day"]),
    ):
        value = candidate.get(metric)
        if (
            value is None
            or not math.isfinite(value)
            or (value < threshold if direction == "min" else value > threshold)
        ):
            reasons.append(f"candidate_{metric}")
    if champion is not None:
        for metric, direction, tolerance in (
            ("recall", "min", options["max_recall_regression"]),
            ("precision", "min", options["max_precision_regression"]),
            ("false_alerts_per_day", "max", options["max_false_alerts_regression"]),
        ):
            old, new = champion.get(metric), candidate.get(metric)
            if old is None or new is None or not math.isfinite(old) or not math.isfinite(new):
                reasons.append(f"comparison_{metric}_unknown")
            elif new < old - tolerance if direction == "min" else new > old + tolerance:
                reasons.append(f"regressed_{metric}")
    return {"passed": not reasons, "reasons": reasons, "champion_metrics": champion}
