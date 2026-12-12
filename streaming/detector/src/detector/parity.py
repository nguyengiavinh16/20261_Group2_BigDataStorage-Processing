"""Compare one bounded Flink replay with the matching R4 Gold projection."""

from collections import Counter
from math import isfinite

from cryptoguard_common.contracts import validate

KEY = ("symbol", "exchange", "window_seconds", "window_start_ts_us")
EXACT = ("window_end_ts_us", "trade_count", "is_complete")
RAW = (
    "volume_base",
    "volume_usd",
    "open",
    "high",
    "low",
    "close",
    "vwap",
    "price_change_pct",
    "taker_buy_ratio",
)
SCORED = ("baseline_volume_usd", "volume_z")
TOLERANCE = 1e-9


def _key(row: dict) -> tuple:
    key = tuple(row[name] for name in KEY)
    if type(key[2]) is not int or type(key[3]) is not int:
        raise ValueError(f"Invalid integral window key {key}")
    return key


def _final_windows(messages: list[dict], run_id: str) -> tuple[dict, int]:
    """Use Kafka order within a partition. Offsets across partitions cannot be ordered."""
    latest, seen = {}, set()
    for message in messages:
        row = message["record"]
        validate(row, "symbol_features_1m.v1")
        if not run_id or row.get("replay_run_id") != run_id:
            raise ValueError("Unexpected replay_run_id")
        key = _key(row)
        position = (message["topic"], message["partition"], message["offset"])
        if position in seen:
            raise ValueError(f"Duplicate Kafka position {position}")
        seen.add(position)
        previous = latest.get(key)
        if previous:
            if position[:2] != (previous["topic"], previous["partition"]):
                raise ValueError(f"Multiple partitions for {key}")
            if message["offset"] < previous["offset"]:
                continue
        latest[key] = message
    return latest, len(messages) - len(latest)


def compare_features(messages: list[dict], gold: list[dict], *, run_id: str) -> dict:
    """Return JSON-safe counts and first discrepancies. Never drop unmatched windows."""
    stream, revisions = _final_windows(messages, run_id)
    batch = {}
    duplicates = Counter()
    for row in gold:
        key = _key(row)
        if key in batch:
            duplicates[key] += 1
        batch[key] = row

    missing = sorted(batch.keys() - stream.keys())
    extra = sorted(stream.keys() - batch.keys())
    errors, examples = Counter(), {}
    maxima = dict.fromkeys(RAW + SCORED, 0.0)
    common = sorted(stream.keys() & batch.keys())
    for key in common:
        message = stream[key]
        for name in EXACT + RAW + SCORED:
            left, right = message["record"][name], batch[key][name]
            if name in EXACT:
                expected = bool if name == "is_complete" else int
                equal = type(left) is type(right) is expected and left == right
            elif left is None or right is None:
                equal = left is right
            elif all(type(x) in (int, float) and isfinite(x) for x in (left, right)):
                delta = abs(left - right)
                maxima[name] = max(maxima[name], delta)
                equal = delta < TOLERANCE
            else:
                equal = False
            if not equal:
                errors[name] += 1
                if name not in examples:
                    examples[name] = {
                        "key": key,
                        "partition": message["partition"],
                        "offset": message["offset"],
                        "flink": left,
                        "gold": right,
                    }
    aligned = bool(common) and not (missing or extra or duplicates)
    return {
        "run_id": run_id,
        "windows": len(common),
        "revisions": revisions,
        "missing_in_flink": missing,
        "extra_in_flink": extra,
        "duplicate_gold_keys": sorted(duplicates),
        "field_errors": dict(errors),
        "first_errors": examples,
        "max_abs_error": maxima,
        "raw_match": aligned and not any(errors[name] for name in EXACT + RAW),
        "full_match": aligned and not errors,
    }
