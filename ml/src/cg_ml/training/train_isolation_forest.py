"""Train unsupervised Isolation Forest pump detector."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import numpy as np

from cg_ml.training.datasets import (
    compute_normal_feature_stats,
    load_labelled_dataset,
    time_based_split,
)
from cg_ml.training.explain import extract_feature_gains
from cg_ml.training.registry import (
    PumpProbabilityPyfunc,
    choose_best_threshold,
    evaluate_predictions,
    save_and_maybe_register,
)
from cg_ml.training.synthetic import FEATURES


def train_isolation_forest_pipeline(
    data_dir: str | Path | None = None,
    allow_synthetic: bool = True,
    synthetic_rows: int = 1500,
    n_estimators: int = 150,
    contamination: float = 0.06,
    precision_k: int = 10,
    seed: int = 42,
    no_mlflow: bool = False,
    promote: bool = False,
    artifact_dir: str | Path | None = None,
    redis_client: Any | None = None,
) -> dict[str, Any]:
    from sklearn.ensemble import IsolationForest

    df = load_labelled_dataset(
        data_dir=data_dir, allow_synthetic=allow_synthetic, synthetic_rows=synthetic_rows, seed=seed
    )
    splits = time_based_split(df)
    feature_stats = compute_normal_feature_stats(splits.train_df)
    normal_train = splits.train_df[splits.train_df["label"] == 0]
    x_fit = normal_train[FEATURES] if len(normal_train) >= 10 else splits.X_train

    clf = IsolationForest(
        n_estimators=n_estimators, contamination=contamination, random_state=seed, n_jobs=-1
    )
    clf.fit(x_fit)

    raw_anom = -np.asarray(clf.decision_function(splits.X_train), dtype=float)
    offset = float(np.quantile(raw_anom, max(0.5, 1.0 - contamination)))
    scale = max(float(np.std(raw_anom)), 0.05)

    wrapper = PumpProbabilityPyfunc(
        estimator=clf,
        model_kind="isolation_forest",
        iforest_offset=offset,
        iforest_scale=scale,
        feature_stats=feature_stats,
        feature_gains=extract_feature_gains(clf),
    )
    val_probs = wrapper.predict_proba_1d(splits.val_df)
    best_thr = choose_best_threshold(splits.y_val, val_probs)
    wrapper.threshold = best_thr
    val_metrics = evaluate_predictions(splits.y_val, val_probs, threshold=best_thr, k=precision_k)
    test_probs = wrapper.predict_proba_1d(splits.test_df)
    test_metrics = evaluate_predictions(splits.y_test, test_probs, threshold=best_thr, k=precision_k)

    metadata = save_and_maybe_register(
        pyfunc_model=wrapper,
        model_name="isolation_forest",
        params={"algorithm": "IsolationForest", "n_estimators": n_estimators, "contamination": contamination, "seed": seed},
        val_metrics=val_metrics,
        test_metrics=test_metrics,
        no_mlflow=no_mlflow,
        promote=promote,
        artifact_dir=artifact_dir,
        redis_client=redis_client,
    )
    return {"model": wrapper, "val_metrics": val_metrics, "test_metrics": test_metrics, "metadata": metadata}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default=None)
    parser.add_argument("--synthetic", action="store_true")
    parser.add_argument("--rows", type=int, default=1500)
    parser.add_argument("--no-mlflow", action="store_true")
    parser.add_argument("--promote", action="store_true")
    args = parser.parse_args()
    train_isolation_forest_pipeline(
        data_dir=args.data_dir,
        allow_synthetic=True if args.synthetic or args.data_dir is None else False,
        synthetic_rows=args.rows,
        no_mlflow=args.no_mlflow,
        promote=args.promote,
    )


if __name__ == "__main__":
    main()
