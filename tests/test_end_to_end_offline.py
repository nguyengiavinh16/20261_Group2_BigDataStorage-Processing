"""End-to-end offline pipeline integration test: R2 Collect/Normalize/Archive -> R4 Batch -> R3 Detector."""

from pathlib import Path

import demo_offline


def test_unified_demo_offline_pipeline(tmp_path: Path):
    assert demo_offline.main(["--keep-dir", str(tmp_path)]) == 0
    res = demo_offline.run_demo(keep_dir=str(tmp_path / "run2"))
    assert res["canonical_trades"] == 5
    assert res["canonical_transfers"] == 2
    assert res["dlq_records"] == 1
    assert res["archived_objects"] == 7
    assert res["labels"] == 3
    assert res["alert"]["alert_type"] == "PUMP_SUSPECTED"
    assert res["alert"]["symbol"] == "PEPE-USDT"
    assert res["gold_features"] >= 2
    assert res["gold_baselines"] >= 2
    assert res["gold_pumps"] == 1
    assert res["gold_wallet_risks"] >= 2
    assert res["data_quality_rows"] >= 1
    assert res["mongo_alerts"] == 1
    assert res["mongo_cases"] == 1
    assert res["mongo_replay_alerts"] == 1
