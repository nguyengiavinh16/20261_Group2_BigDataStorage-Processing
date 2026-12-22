"""R4's parquet package → the two files MLS-08 trains on, without Spark.

    PYTHONPATH=ml/src python -m cg_ml.training.local_export --gold <package>/gold

Writes data/tmp/gold_features.parquet (binance, 60 s windows, without storage column `window_start`)
and data/tmp/pump_cases.csv (gold.pump_cases as is). Then run check_data and train.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

FEATURES = "symbol_features_1m.parquet"
CASES = "pump_cases.parquet"


def export(gold_dir: Path, out_dir: Path, exchange: str = "binance") -> dict[str, int]:
    for name in (FEATURES, CASES):
        if not (gold_dir / name).exists():
            raise FileNotFoundError(
                f"{gold_dir / name} not found: --gold must be the package's gold/ directory "
                "(ls it: symbol_features_1m.parquet, pump_cases.parquet, ...)"
            )
    features = pd.read_parquet(gold_dir / FEATURES)
    features = features[(features["exchange"] == exchange) & (features["window_seconds"] == 60)]
    cases = pd.read_parquet(gold_dir / CASES)
    out_dir.mkdir(parents=True, exist_ok=True)
    features.drop(columns=["window_start"], errors="ignore").to_parquet(
        out_dir / "gold_features.parquet", index=False
    )
    cases.to_csv(out_dir / "pump_cases.csv", index=False)
    return {"feature_rows": len(features), "pump_cases": len(cases)}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--gold", required=True, type=Path, help="the R4 package's gold/ directory")
    parser.add_argument("--exchange", default="binance")
    parser.add_argument("--out-dir", type=Path, default=Path("data/tmp"))
    args = parser.parse_args(argv)
    counts = export(args.gold, args.out_dir, args.exchange)
    print(f"wrote {args.out_dir}/gold_features.parquet and pump_cases.csv: {counts}")


if __name__ == "__main__":
    main()
