"""Export source-tagged Gold from Iceberg or a local R4 Parquet snapshot."""

import argparse
import json
from datetime import date
from pathlib import Path

from cg_ml.mllib.data import day_us
from cg_ml.mllib.spec import DAY_US
from cg_ml.training.provenance import SOURCES, recover_local, recover_spark


def export_frames(args):
    lo = day_us(args.start) if args.start else 0
    hi = day_us(args.end) + DAY_US if args.end else 2**63 - 1
    if args.data_dir:
        import pandas as pd

        root = args.data_dir
        gold = pd.read_parquet(root / "gold/symbol_features_1m.parquet")
        gold = gold.loc[
            (gold.exchange == args.exchange)
            & (gold.window_seconds == 60)
            & gold.window_start_ts_us.between(lo, hi - 1)
        ]
        cases = root / "gold/pump_cases.parquet"
        labels = None if args.source == "live" else pd.read_parquet(cases)
        return recover_local(gold, root / "silver/trades.parquet"), labels

    from pyspark.sql import functions as sf

    from cg_batch.spark_session import get_spark
    from cryptoguard_common.config import load_config

    cfg = load_config()
    cat = cfg["iceberg"]["catalog_name"]
    spark = get_spark("cg-ml-export", cfg)
    try:
        gold = spark.table(f"{cat}.gold.symbol_features_1m").where(
            (sf.col("exchange") == args.exchange)
            & (sf.col("window_seconds") == 60)
            & sf.col("window_start_ts_us").between(lo, hi - 1)
        )
        gold = recover_spark(
            gold,
            lambda: spark.table(f"{cat}.silver.trades").where(
                sf.col("event_ts_us").between(lo, hi - 1)
            ),
        )
        if args.source != "all":
            gold = gold.where(sf.col("source") == args.source)
        labels = None if args.source == "live" else spark.table(f"{cat}.gold.pump_cases").toPandas()
        return gold.toPandas(), labels
    finally:
        spark.stop()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--data-dir", type=Path, help="local directory containing gold/ and silver/"
    )
    parser.add_argument("--from", dest="start", type=date.fromisoformat)
    parser.add_argument("--to", dest="end", type=date.fromisoformat)
    parser.add_argument("--exchange", default="binance")
    parser.add_argument("--source", choices=("all", *SOURCES), default="all")
    parser.add_argument("--out-dir", type=Path, default=Path("data/tmp"))
    args = parser.parse_args(argv)
    if not args.data_dir and not (args.start and args.end):
        parser.error("Iceberg requires --from and --to")
    if args.exchange == "ALL" or (args.start and args.end and args.start > args.end):
        parser.error("use a concrete exchange and an ordered UTC date range")
    features, cases = export_frames(args)
    if not features.source.isin(SOURCES).all():
        raise ValueError("unknown source, refusing export")
    if args.source != "all":
        features = features.loc[features.source == args.source]
    if features.empty:
        raise ValueError("no features matching selection")
    out = args.out_dir
    out.mkdir(parents=True, exist_ok=True)
    features.drop(columns=["window_start"], errors="ignore").to_parquet(
        out / "gold_features.parquet", index=False
    )
    if cases is not None:
        cases.to_csv(out / "pump_cases.csv", index=False)
    print(
        json.dumps(
            {
                "rows": len(features),
                "by_source": features.source.value_counts().to_dict(),
                "output": str(out),
            }
        )
    )


if __name__ == "__main__":
    main()
