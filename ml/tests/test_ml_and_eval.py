from pathlib import Path

import pytest

from cg_ml.training.datasets import time_based_split
from cg_ml.training.synthetic import generate_synthetic_dataset


def test_synthetic_and_time_split_no_leakage():
    df = generate_synthetic_dataset(n_samples=200, pump_ratio=0.1, seed=42)
    assert len(df) == 200
    splits = time_based_split(df)
    assert splits.train_df["window_start"].max() < splits.val_df["window_start"].min()
    assert splits.val_df["window_start"].max() < splits.test_df["window_start"].min()


def test_train_iforest_xgboost_and_no_fake_redis_promote(tmp_path: Path):
    pytest.importorskip("sklearn")
    pytest.importorskip("xgboost")

    from cg_ml.evaluation.evaluate_alerts import run_demo_evaluation
    from cg_ml.training.explain import explain_prediction
    from cg_ml.training.registry import load_local_pyfunc
    from cg_ml.training.train_isolation_forest import train_isolation_forest_pipeline
    from cg_ml.training.train_xgboost import train_xgboost_pipeline

    class StubRedis:
        def __init__(self):
            self.store = {}

        def set(self, k, v):
            self.store[k] = v

    stub = StubRedis()
    if_res = train_isolation_forest_pipeline(
        synthetic_rows=300, no_mlflow=True, promote=True, artifact_dir=tmp_path / "if", redis_client=stub
    )
    assert if_res["metadata"]["promoted_uri"] is None
    assert "model:pump:current" not in stub.store
    assert (tmp_path / "if" / "model.pkl").exists()

    xgb_res = train_xgboost_pipeline(
        synthetic_rows=300, n_estimators=30, no_mlflow=True, promote=True, artifact_dir=tmp_path / "xgb", redis_client=stub
    )
    assert xgb_res["test_metrics"]["pr_auc"] > 0.8
    assert "model:pump:current" not in stub.store

    pyfunc = load_local_pyfunc(tmp_path / "xgb")
    reasons = explain_prediction(
        pyfunc.estimator,
        {"volume_z": 14.2, "price_change_pct": 55.0, "taker_buy_ratio": 0.92, "trade_count": 1200, "volume_usd": 200000, "qty_entropy": 1.8},
        feature_stats=pyfunc.feature_stats,
        feature_gains=pyfunc.feature_gains,
        top_k=3,
    )
    assert len(reasons) == 3 and reasons[0]["code"].startswith("ML_")

    rep = run_demo_evaluation(n_samples=400, output_dir=tmp_path)
    assert len(rep["detectors"]) == 4
    assert (tmp_path / "evaluation_report.json").exists()
    assert (tmp_path / "evaluation_report.md").exists()
