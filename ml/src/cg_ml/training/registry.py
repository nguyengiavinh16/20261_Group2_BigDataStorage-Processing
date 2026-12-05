"""Model evaluation metrics, PyFunc probability wrapper, MLflow registration & Redis promotion."""

from __future__ import annotations

import json
import os
import pickle
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from cg_ml.training.datasets import ensure_feature_columns
from cg_ml.training.synthetic import FEATURES
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger
from cryptoguard_common.paths import repo_root
from cryptoguard_common.timeutil import now_us, us_to_iso

log = get_logger("cg_ml.registry")
ARTIFACTS_DIR = repo_root() / "ml" / "artifacts"
REGISTERED_MODEL_NAME = "pump_detector"
REDIS_MODEL_KEY = "model:pump:current"

try:
    import mlflow
    import mlflow.pyfunc

    _BasePyfunc = mlflow.pyfunc.PythonModel
except Exception:  # pragma: no cover
    mlflow = None  # type: ignore[assignment]

    class _BasePyfunc:  # type: ignore[no-redef]
        pass


class PumpProbabilityPyfunc(_BasePyfunc):
    def __init__(
        self,
        estimator: Any,
        model_kind: str,
        threshold: float = 0.5,
        iforest_offset: float = 0.0,
        iforest_scale: float = 0.1,
        feature_stats: dict[str, dict[str, float]] | None = None,
        feature_gains: dict[str, float] | None = None,
    ) -> None:
        self.estimator = estimator
        self.model_kind = model_kind
        self.threshold = float(threshold)
        self.iforest_offset = float(iforest_offset)
        self.iforest_scale = max(float(iforest_scale), 1e-4)
        self.feature_stats = feature_stats or {}
        self.feature_gains = feature_gains or {}

    def predict_proba_1d(self, data: pd.DataFrame) -> np.ndarray:
        X = ensure_feature_columns(data)[FEATURES]
        if self.model_kind == "xgboost":
            probs = self.estimator.predict_proba(X)[:, 1]
        elif self.model_kind == "isolation_forest":
            raw = -np.asarray(self.estimator.decision_function(X), dtype=float)
            z = np.clip((raw - self.iforest_offset) / self.iforest_scale, -30.0, 30.0)
            probs = 1.0 / (1.0 + np.exp(-z))
        else:
            raise ValueError(f"Unknown model_kind: {self.model_kind}")
        return np.clip(np.asarray(probs, dtype=float), 0.0, 1.0)

    def predict(self, context: Any, model_input: pd.DataFrame, params: dict[str, Any] | None = None) -> np.ndarray:
        return self.predict_proba_1d(model_input)


def precision_at_k_array(y_true: np.ndarray, y_scores: np.ndarray, k: int = 10) -> float:
    if len(y_true) == 0 or k <= 0:
        return 0.0
    k_eff = min(int(k), len(y_true))
    top_idx = np.argsort(-np.asarray(y_scores, dtype=float), kind="mergesort")[:k_eff]
    return float(np.mean(np.asarray(y_true)[top_idx] == 1))


def choose_best_threshold(y_val: np.ndarray, val_probs: np.ndarray, min_precision: float = 0.40) -> float:
    from sklearn.metrics import precision_recall_curve

    if len(y_val) == 0 or int(np.sum(y_val)) == 0:
        return 0.5
    precisions, recalls, thresholds = precision_recall_curve(y_val, val_probs)
    if len(thresholds) == 0:
        return 0.5
    best_thr, best_f1 = 0.5, -1.0
    for idx, thr in enumerate(thresholds):
        p, r = float(precisions[idx]), float(recalls[idx])
        if p + r <= 0:
            continue
        f1 = 2.0 * p * r / (p + r)
        bonus = 0.05 if p >= min_precision else 0.0
        if f1 + bonus > best_f1:
            best_f1, best_thr = f1 + bonus, float(thr)
    return float(np.clip(best_thr, 0.05, 0.95))


def evaluate_predictions(y_true: np.ndarray, probs: np.ndarray, threshold: float, k: int = 10) -> dict[str, float]:
    from sklearn.metrics import average_precision_score, f1_score, precision_score, recall_score, roc_auc_score

    y_arr = np.asarray(y_true, dtype=int)
    p_arr = np.clip(np.asarray(probs, dtype=float), 0.0, 1.0)
    preds = (p_arr >= threshold).astype(int)
    both = len(np.unique(y_arr)) >= 2
    return {
        "pr_auc": round(float(average_precision_score(y_arr, p_arr)) if both else 0.0, 4),
        "roc_auc": round(float(roc_auc_score(y_arr, p_arr)) if both else 0.0, 4),
        "precision_at_k": round(precision_at_k_array(y_arr, p_arr, k=k), 4),
        "precision": round(float(precision_score(y_arr, preds, zero_division=0)), 4),
        "recall": round(float(recall_score(y_arr, preds, zero_division=0)), 4),
        "f1": round(float(f1_score(y_arr, preds, zero_division=0)), 4),
        "threshold": round(float(threshold), 4),
    }


def promote_model_in_redis(version: str | int, redis_client: Any | None = None) -> str:
    uri = f"models:/{REGISTERED_MODEL_NAME}/{version}"
    if redis_client is not None:
        redis_client.set(REDIS_MODEL_KEY, uri)
        return uri
    import redis  # type: ignore[import-untyped]

    cfg = load_config()
    r = redis.Redis.from_url(cfg["redis"]["url"], decode_responses=True, socket_timeout=2.0)
    r.set(REDIS_MODEL_KEY, uri)
    return uri


def save_and_maybe_register(
    *,
    pyfunc_model: PumpProbabilityPyfunc,
    model_name: str,
    params: dict[str, Any],
    val_metrics: dict[str, float],
    test_metrics: dict[str, float],
    no_mlflow: bool = False,
    promote: bool = False,
    artifact_dir: str | Path | None = None,
    redis_client: Any | None = None,
) -> dict[str, Any]:
    out_dir = Path(artifact_dir) if artifact_dir else (ARTIFACTS_DIR / model_name)
    out_dir.mkdir(parents=True, exist_ok=True)
    pkl_path = out_dir / "model.pkl"
    with pkl_path.open("wb") as fh:
        pickle.dump(pyfunc_model, fh)

    metadata: dict[str, Any] = {
        "model_name": model_name,
        "trained_at": us_to_iso(now_us()),
        "features": FEATURES,
        "threshold": pyfunc_model.threshold,
        "params": params,
        "val_metrics": val_metrics,
        "test_metrics": test_metrics,
        "feature_stats": pyfunc_model.feature_stats,
        "feature_gains": pyfunc_model.feature_gains,
        "artifact_path": str(pkl_path),
        "mlflow_run_id": None,
        "promoted_uri": None,
    }

    registered_version: str | None = None
    if not no_mlflow and mlflow is not None:
        cfg = load_config()
        os.environ.setdefault("MLFLOW_S3_ENDPOINT_URL", cfg["storage"]["endpoint"])
        try:
            mlflow.set_tracking_uri(cfg["mlflow"]["tracking_uri"])
            mlflow.set_experiment(cfg["mlflow"]["experiment"])
            with mlflow.start_run(run_name=model_name) as run:
                metadata["mlflow_run_id"] = run.info.run_id
                mlflow.log_params({k: str(v) for k, v in params.items()})
                mlflow.log_metrics({f"val_{k}": float(v) for k, v in val_metrics.items()})
                mlflow.log_metrics({f"test_{k}": float(v) for k, v in test_metrics.items()})
                mlflow.pyfunc.log_model(artifact_path="model", python_model=pyfunc_model)
                if promote:
                    mv = mlflow.register_model(f"runs:/{run.info.run_id}/model", REGISTERED_MODEL_NAME)
                    registered_version = str(mv.version)
        except Exception as exc:  # noqa: BLE001
            log.warning("MLflow registration skipped (%s)", exc)

    # Guard against fake Redis promotion when --no-mlflow is passed or MLflow fails.
    if promote and registered_version is not None:
        metadata["promoted_uri"] = promote_model_in_redis(registered_version, redis_client=redis_client)

    (out_dir / "metadata.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    return metadata


def load_local_pyfunc(model_dir_or_pkl: str | Path) -> PumpProbabilityPyfunc:
    p = Path(model_dir_or_pkl)
    if p.is_dir():
        p = p / "model.pkl"
    with p.open("rb") as fh:
        return pickle.load(fh)
