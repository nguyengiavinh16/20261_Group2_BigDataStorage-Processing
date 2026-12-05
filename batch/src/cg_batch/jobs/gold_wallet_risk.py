"""Compute cg.gold.wallet_risk from wallet_edges + silver.labels and export to Redis/Mongo (BAT-09)."""

from __future__ import annotations

import argparse
from datetime import date as dt_date
from typing import Any

from cg_batch.graph.taint import compute_wallet_risk, sync_wallet_risk_to_redis
from cg_batch.s3 import validate_date_str
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger
from cryptoguard_common.reference import exchange_wallets as load_exchange_wallets

log = get_logger("cg_batch.jobs.gold_wallet_risk")


def filter_active_labels_for_date(labels: list[dict[str, Any]], date_str: str) -> dict[str, dict[str, Any]]:
    validate_date_str(date_str)
    seeds: dict[str, dict[str, Any]] = {}
    for row in labels:
        addr = str(row.get("entity_id") or row.get("address") or "").strip().lower()
        if not addr:
            continue
        conf = float(row.get("confidence") or 1.0)
        src = str(row.get("source") or "seed")
        if addr not in seeds:
            seeds[addr] = {"confidence": conf, "sources": [src]}
        else:
            seeds[addr]["confidence"] = max(seeds[addr]["confidence"], conf)
            if src not in seeds[addr]["sources"]:
                seeds[addr]["sources"].append(src)
    return seeds


def run_gold_wallet_risk(
    date_str: str,
    *,
    max_hops: int = 4,
    decay: float = 0.5,
    push_redis: bool = True,
) -> int:
    d = validate_date_str(date_str)
    cfg = load_config()
    spark = get_spark(f"cg-gold-wallet-risk-{d}", cfg)
    edges = [r.asDict(recursive=True) for r in spark.table("cg.gold.wallet_edges").collect()]
    labels = [r.asDict(recursive=True) for r in spark.table("cg.silver.labels").collect()]
    seeds = filter_active_labels_for_date(labels, d)
    exch_addrs = list(load_exchange_wallets().keys())
    rows = compute_wallet_risk(edges, seeds, exch_addrs, max_hops=max_hops, decay=decay)
    as_of = dt_date.fromisoformat(d)
    for r in rows:
        r["as_of_date"] = as_of
    if rows:
        spark.createDataFrame(rows).writeTo("cg.gold.wallet_risk").overwritePartitions()
    if push_redis and rows:
        import redis  # type: ignore[import-untyped]

        r_client = redis.Redis.from_url(cfg["redis"]["url"], decode_responses=True)
        sync_wallet_risk_to_redis(rows, edges, r_client)
    return len(rows)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--max-hops", type=int, default=4)
    parser.add_argument("--decay", type=float, default=0.5)
    parser.add_argument("--no-redis", action="store_true")
    args = parser.parse_args()
    cnt = run_gold_wallet_risk(
        args.date, max_hops=args.max_hops, decay=args.decay, push_redis=not args.no_redis
    )
    log.info("wrote %d gold.wallet_risk rows", cnt)


if __name__ == "__main__":
    main()
