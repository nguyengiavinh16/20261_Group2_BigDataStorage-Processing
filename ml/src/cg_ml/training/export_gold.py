"""Export gold.symbol_features_1m and gold.pump_cases to local files for training (needs Spark).

PYTHONPATH=batch/src:ml/src python -m cg_ml.training.export_gold --from 2026-11-01 --to 2026-11-07
"""

import argparse
from pathlib import Path

from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--from", dest="start", required=True, help="YYYY-MM-DD, inclusive")
    parser.add_argument("--to", dest="end", required=True, help="YYYY-MM-DD, inclusive")
    parser.add_argument("--exchange", default="binance")
    parser.add_argument("--out-dir", type=Path, default=Path("data/tmp"))
    args = parser.parse_args()

    from pyspark.sql import functions as sf

    cfg = load_config()
    catalog = cfg["iceberg"]["catalog_name"]
    spark = get_spark("cg-ml-export", cfg)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    features = spark.table(f"{catalog}.gold.symbol_features_1m").where(
        (sf.col("exchange") == args.exchange)
        & (sf.col("window_seconds") == 60)
        & sf.to_date("window_start").between(args.start, args.end)
    )
    # toPandas collects on the driver: fine for the local data budget, size the driver for P4
    features.drop("window_start").toPandas().to_parquet(
        args.out_dir / "gold_features.parquet", index=False
    )
    spark.table(f"{catalog}.gold.pump_cases").toPandas().to_csv(
        args.out_dir / "pump_cases.csv", index=False
    )
    spark.stop()


if __name__ == "__main__":
    main()
