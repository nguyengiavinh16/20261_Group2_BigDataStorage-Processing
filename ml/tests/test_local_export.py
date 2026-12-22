"""local_export: R4 package → training inputs; friendly errors for the mistakes seen in practice."""

import sys

import pandas as pd
import pytest

from cg_ml.training import local_export
from cg_ml.training.train import load_event_set, read_features


def write_package(gold):
    gold.mkdir()
    rows = [
        {
            "symbol": "A-BTC",
            "exchange": ex,
            "window_seconds": ws,
            "window_start": pd.Timestamp("2020-11-03", tz="UTC"),
            "window_start_ts_us": 1,
        }
        for ex, ws in [("binance", 60), ("ALL", 60), ("binance", 300)]
    ]
    pd.DataFrame(rows).to_parquet(gold / local_export.FEATURES, index=False)
    pd.DataFrame(
        [
            {
                "pump_id": "x",
                "symbol": "A-BTC",
                "exchange": "binance",
                "announce_ts_us": 1,
                "has_trade_data": True,
            }
        ]
    ).to_parquet(gold / local_export.CASES, index=False)


def test_export_filters_like_export_gold_and_drops_window_start(tmp_path, capsys):
    write_package(tmp_path / "gold")
    out = tmp_path / "out"
    local_export.main(["--gold", str(tmp_path / "gold"), "--out-dir", str(out)])
    assert "feature_rows': 1" in capsys.readouterr().out
    feats = read_features(out / "gold_features.parquet")
    assert list(feats["exchange"]) == ["binance"] and "window_start" not in feats.columns
    # the CSV is what train/check_data read: the BTC-quoted case is kept only for symbols with USD volume
    assert load_event_set(out / "pump_cases.csv").events == []
    kept = load_event_set(out / "pump_cases.csv", usd_symbols=frozenset({"A-BTC"})).events
    assert [e.event_id for e in kept] == ["x"]


def test_wrong_gold_directory_says_what_to_pass(tmp_path):
    with pytest.raises(FileNotFoundError, match="gold/ directory"):
        local_export.export(tmp_path, tmp_path / "out")


def test_missing_training_input_says_how_to_create_it(tmp_path):
    with pytest.raises(FileNotFoundError, match="local_export"):
        read_features(tmp_path / "data" / "tmp" / "gold_features.parquet")
    with pytest.raises(FileNotFoundError, match="local_export"):
        load_event_set(tmp_path / "pump_cases.csv")


def test_missing_detector_path_gives_an_actionable_message(monkeypatch):
    monkeypatch.delitem(sys.modules, "cg_ml.training.models", raising=False)
    monkeypatch.setitem(sys.modules, "detector", None)  # import now raises ModuleNotFoundError
    monkeypatch.setitem(sys.modules, "detector.rules", None)
    with pytest.raises(ModuleNotFoundError, match="PYTHONPATH=ml/src:streaming/detector/src"):
        __import__("cg_ml.training.models")
