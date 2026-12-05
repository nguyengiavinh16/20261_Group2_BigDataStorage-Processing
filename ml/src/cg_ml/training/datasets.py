"""Dataset loader and leakage-free chronological train/val/test splitter."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

from cg_ml.training.synthetic import FEATURES, generate_synthetic_dataset
from cryptoguard_common.config import load_config
from cryptoguard_common.paths import repo_root


@dataclass
class DatasetSplits:
    train_df: pd.DataFrame
    val_df: pd.DataFrame
    test_df: pd.DataFrame

    @property
    def X_train(self) -> pd.DataFrame:
        return self.train_df[FEATURES]

    @property
    def y_train(self) -> np.ndarray:
        return self.train_df["label"].to_numpy(dtype=int)

    @property
    def X_val(self) -> pd.DataFrame:
        return self.val_df[FEATURES]

    @property
    def y_val(self) -> np.ndarray:
        return self.val_df["label"].to_numpy(dtype=int)

    @property
    def X_test(self) -> pd.DataFrame:
        return self.test_df[FEATURES]

    @property
    def y_test(self) -> np.ndarray:
        return self.test_df["label"].to_numpy(dtype=int)


def ensure_feature_columns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    if "qty_entropy" not in out.columns:
        out["qty_entropy"] = 0.0
    for col in FEATURES:
        if col not in out.columns:
            raise ValueError(f"Missing required feature column: {col}")
        out[col] = (
            pd.to_numeric(out[col], errors="coerce")
            .replace([np.inf, -np.inf], np.nan)
            .fillna(0.0)
            .astype(float)
        )
    return out


def compute_normal_feature_stats(df: pd.DataFrame) -> dict[str, dict[str, float]]:
    clean = ensure_feature_columns(df)
    normal = clean[clean["label"] == 0] if "label" in clean.columns else clean
    if normal.empty:
        normal = clean
    return {
        f: {
            "mean": float(normal[f].mean()),
            "std": max(float(normal[f].std(ddof=0)), 1e-6),
        }
        for f in FEATURES
    }


def time_based_split(
    df: pd.DataFrame,
    train_frac: float = 0.6,
    val_frac: float = 0.2,
) -> DatasetSplits:
    ordered = df.sort_values("window_start").reset_index(drop=True)
    n = len(ordered)
    i1 = int(n * train_frac)
    i2 = int(n * (train_frac + val_frac))
    return DatasetSplits(
        train_df=ordered.iloc[:i1].reset_index(drop=True),
        val_df=ordered.iloc[i1:i2].reset_index(drop=True),
        test_df=ordered.iloc[i2:].reset_index(drop=True),
    )


def load_from_spark_gold() -> pd.DataFrame:
    from cg_batch.spark_session import get_spark

    cfg = load_config()
    spark = get_spark("cg-ml-load-gold", cfg)
    feats_df = spark.table("cg.gold.symbol_features_1m").toPandas()
    cases_df = spark.table("cg.gold.pump_cases").toPandas()
    if "label" not in feats_df.columns:
        feats_df["label"] = 0
    if not cases_df.empty:
        pump_keys = set(zip(cases_df["exchange"], cases_df["symbol"]))
        mask = feats_df.apply(lambda r: (r["exchange"], r["symbol"]) in pump_keys, axis=1)
        feats_df.loc[mask, "label"] = 1
    return ensure_feature_columns(feats_df)


def load_labelled_dataset(
    *,
    data_dir: str | Path | None = None,
    allow_synthetic: bool = True,
    synthetic_rows: int = 1500,
    seed: int = 42,
) -> pd.DataFrame:
    base = Path(data_dir) if data_dir else (repo_root() / "data" / "ml")
    for name in ("features.parquet", "synthetic_features.parquet", "features.csv", "synthetic_features.csv"):
        p = base / name
        if p.exists():
            df = pd.read_parquet(p) if p.suffix == ".parquet" else pd.read_csv(p)
            return ensure_feature_columns(df)
    if not allow_synthetic:
        raise FileNotFoundError(f"No ML dataset found under {base}")
    return ensure_feature_columns(generate_synthetic_dataset(n_samples=synthetic_rows, seed=seed))
