"""Aggregate cg.silver.onchain_transfers into cg.gold.wallet_edges (BAT-08)."""

from __future__ import annotations

import argparse
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import date as dt_date, timedelta
from typing import Any

from cg_batch.s3 import validate_date_str
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import now_us

log = get_logger("cg_batch.jobs.gold_wallet_edges")


def aggregate_transfers_to_edges(
    transfers: Iterable[Mapping[str, Any]], min_usd: float = 1.0
) -> list[dict[str, Any]]:
    acc: dict[tuple[str, str, str], list[Any]] = defaultdict(lambda: [0.0, 0, None, None])
    for tx in transfers:
        if tx.get("removed") or tx.get("status") == "reorged":
            continue
        src = str(tx.get("from_address") or "").strip().lower()
        dst = str(tx.get("to_address") or "").strip().lower()
        tok = str(tx.get("token_symbol") or "USDT").strip().upper()
        usd_raw = tx.get("amount_usd")
        if not src or not dst or src == dst or usd_raw is None:
            continue
        usd = float(usd_raw)
        if usd <= 0:
            continue
        ts_us = int(tx.get("block_ts_us") or now_us())
        entry = acc[(src, dst, tok)]
        entry[0] += usd
        entry[1] += 1
        entry[2] = ts_us if entry[2] is None else min(entry[2], ts_us)
        entry[3] = ts_us if entry[3] is None else max(entry[3], ts_us)

    return [
        {
            "src": src,
            "dst": dst,
            "token_symbol": tok,
            "total_usd": round(tot_usd, 4),
            "tx_count": int(cnt),
            "first_ts_us": first_us,
            "last_ts_us": last_us,
        }
        for (src, dst, tok), (tot_usd, cnt, first_us, last_us) in sorted(acc.items())
        if tot_usd >= min_usd
    ]


def run_gold_wallet_edges(date_str: str | None = None, lookback_days: int = 30) -> int:
    from pyspark.sql import functions as F

    cfg = load_config()
    spark = get_spark("cg-gold-wallet-edges", cfg)
    df = spark.table("cg.silver.onchain_transfers").filter(
        (F.col("status") == "confirmed") & F.col("amount_usd").isNotNull() & (F.col("amount_usd") > 0)
    )
    if date_str:
        end_d = dt_date.fromisoformat(validate_date_str(date_str))
        start_d = end_d - timedelta(days=max(1, lookback_days) - 1)
        df = df.filter((F.to_date("block_ts") >= F.lit(start_d)) & (F.to_date("block_ts") <= F.lit(end_d)))

    edges_df = (
        df.filter(F.col("from_address") != F.col("to_address"))
        .groupBy(
            F.lower("from_address").alias("src"),
            F.lower("to_address").alias("dst"),
            F.col("token_symbol"),
        )
        .agg(
            F.sum("amount_usd").alias("total_usd"),
            F.count("*").alias("tx_count"),
            F.min("block_ts_us").alias("first_ts_us"),
            F.max("block_ts_us").alias("last_ts_us"),
        )
        .filter(F.col("total_usd") >= 1.0)
        .withColumn("as_of_date", F.lit(dt_date.fromisoformat(validate_date_str(date_str)) if date_str else F.current_date()))
    )
    edges_df.writeTo("cg.gold.wallet_edges").overwritePartitions()
    return int(edges_df.count())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default=None)
    parser.add_argument("--days", type=int, default=30)
    args = parser.parse_args()
    log.info("wrote %d gold.wallet_edges rows", run_gold_wallet_edges(args.date, args.days))


if __name__ == "__main__":
    main()
