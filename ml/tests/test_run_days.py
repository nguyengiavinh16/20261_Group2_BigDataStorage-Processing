"""run.py: symbol-days are counted from the replayed features instead of being typed by hand."""

import json

from cg_ml.evaluation.run import symbol_days_from_features

DAY = 86_400_000_000


def rec(symbol, day, volume_z, complete=True):
    return {
        "symbol": symbol,
        "window_start_ts_us": 20_000 * DAY + day * DAY + 5,
        "volume_z": volume_z,
        "is_complete": complete,
    }


def test_counts_symbol_days_with_a_baseline_and_complete_windows(tmp_path):
    rows = [
        rec("A-USDT", 0, 1.0),
        rec("A-USDT", 0, 2.0),  # same symbol-day twice
        rec("A-USDT", 1, 1.0),
        rec("B-USDT", 0, None),  # no baseline: no detector can alert
        rec("C-USDT", 0, 1.0, complete=False),
    ]
    path = tmp_path / "features.jsonl"
    path.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")
    assert symbol_days_from_features(path) == 2


def test_days_are_scoped_to_replay_run_for_jsonl_and_parquet(tmp_path):
    import pandas as pd

    rows = [
        rec("A-USDT", 0, 1.0) | {"replay_run_id": "chosen"},
        rec("A-USDT", 1, 1.0) | {"replay_run_id": "other"},
        rec("B-USDT", 0, None) | {"replay_run_id": "chosen"},
        rec("C-USDT", 0, 2.0, complete=False) | {"replay_run_id": "chosen"},
    ]
    jsonl, parquet = tmp_path / "features.jsonl", tmp_path / "features.parquet"
    jsonl.write_text("\n".join(json.dumps(row) for row in rows))
    pd.DataFrame(rows).to_parquet(parquet, index=False)
    for path in (jsonl, parquet):
        assert symbol_days_from_features(path, "chosen") == 1
        assert symbol_days_from_features(path, "absent") == 0
