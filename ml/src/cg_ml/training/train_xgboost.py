"""Train supervised XGBoost pump classifier."""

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


def train_xgboost_pipeline(
    data_dir: str | Path | None = None,
    allow_synthetic: bool = True,
    synthetic_rows: int = 1500,
    n_estimators: int = 120,
    max_depth: int = 4,
    learning_rate: float = 0.08,
    precision_k: int = 10,
    seed: int = 42,
    no_mlflow: bool = False,
    promote: bool = False,
    artifact_dir: str | Path | None = None,
    redis_client: Any | None = None,
) -> dict[str, Any]:
    from xgboost import XGBClassifier

    df = load_labelled_dataset(
        data_dir=data_dir, allow_synthetic=allow_synthetic, synthetic_rows=synthetic_rows, seed=seed
    )
    splits = time_based_split(df)
    feature_stats = compute_normal_feature_stats(splits.train_df)
    pos = max(1, int(np.sum(splits.y_train == 1)))
    neg = max(1, int(np.sum(splits.y_train == 0)))

    clf = XGBClassifier(
        n_estimators=n_estimators,
        max_depth=max_depth,
        learning_rate=learning_rate,
        subsample=0.85,
        colsample_bytree=0.9,
        scale_pos_weight=round(neg / pos, 3),
        eval_metric="logloss",
        random_state=seed,
        n_jobs=1,
    )
    clf.fit(splits.X_train, splits.y_train)

    wrapper = PumpProbabilityPyfunc(
        estimator=clf,
        model_kind="xgboost",
        feature_stats=feature_stats,
        feature_gains=extract_feature_gains(clf),
    )
    val_probs = wrapper.predict_proba_1d(splits.val_df)
    best_thr = choose_best_threshold(splits.y_val, val_probs, min_precision=0.5)
    wrapper.threshold = best_thr
    val_metrics = evaluate_predictions(splits.y_val, val_probs, threshold=best_thr, k=precision_k)
    test_probs = wrapper.predict_proba_1d(splits.test_df)
    test_metrics = evaluate_predictions(splits.y_test, test_probs, threshold=best_thr, k=precision_k)

    metadata = save_and_maybe_register(
        pyfunc_model=wrapper,
        model_name="xgboost",
        params={"algorithm": "XGBClassifier", "n_estimators": n_estimators, "max_depth": max_depth, "seed": seed},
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
    train_xgboost_pipeline(
        data_dir=args.data_dir,
        allow_synthetic=True if args.synthetic or args.data_dir is None else False,
        synthetic_rows=args.rows,
        no_mlflow=args.no_mlflow,
        promote=args.promote,
    )


if __name__ == "__main__":
    main()
