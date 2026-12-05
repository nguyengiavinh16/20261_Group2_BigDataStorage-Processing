"""Load Bronze Sapienza pump-and-dump CSVs into cg.gold.pump_cases."""

from __future__ import annotations

import argparse

from cg_batch.ingest.pump_dataset import parse_pump_csv
from cg_batch.s3 import BronzeStore
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--local-dir", default=None)
    args = parser.parse_args()
    store = BronzeStore(local_dir=args.local_dir)
    rows = []
    for k in store.list_keys("pump_dataset/"):
        if k.lower().endswith(".csv"):
            for ev in parse_pump_csv(store.get_bytes(k)):
                rows.append(
                    {
                        "pump_id": ev["pump_id"],
                        "symbol": ev["symbol"],
                        "exchange": ev["exchange"],
                        "announce_ts_us": ev["announce_ts_us"],
                        "source": ev["source"],
                        "has_trade_data": True,
                        "notes": "",
                    }
                )
    if rows:
        spark = get_spark("cg-silver-pump-events", load_config())
        spark.createDataFrame(rows).writeTo("cg.gold.pump_cases").overwritePartitions()


if __name__ == "__main__":
    main()
