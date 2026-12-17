"""silver.onchain_transfers + silver.labels → gold.wallet_edges, gold.wallet_risk (+ Redis/Mongo) (BAT-08/09).

    PYTHONPATH=batch/src python -m cg_batch.jobs.wallet_graph --date 2026-11-20 [--no-export]
    # cluster: submitted by the aws_eth_transfers_daily DAG after silver_onchain

1. Transfers of the graph.window_days ending on --date (status confirmed; Silver only holds tracked tokens).
2. gold.wallet_edges: grouped by (src, dst, token_symbol); the as_of_date partition is overwritten.
3. Seeds: wallet labels with a graph.seed_labels label valid at the end of --date (cg_batch.graph.risk).
4. cg_batch.graph.spark_graph: taint (graph.max_hops rounds), nearest bad seed, PageRank
   (graph.pagerank_iterations rounds), fan-in/out → gold.wallet_risk (as_of_date partition overwritten).
   Formula in batch/README.md ("Wallet risk formula"); the pure reference is cg_batch.graph.risk.
5. Export: Redis wallet_risk:<address> (risk_score ≥ graph.redis_min_risk, TTL 3 days),
   exchange_wallet:<address> (no TTL), Mongo wallet_risk (risk_score ≥ graph.mongo_min_risk, _id = address;
   documents of earlier runs that this run did not write are deleted).
"""

import argparse
import logging
import time
from datetime import date

from cg_batch.graph import risk, spark_graph
from cg_batch.spark_io import day_predicate
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.timeutil import now_us

log = get_logger("cg_batch.jobs.wallet_graph")
LABELLED_SCHEMA = "address string, label_score double, sources array<string>, seed_source string"
EXPORT_BATCH = 1_000


def labelled_rows(label_rows, *, as_of: str, seed_labels) -> list[dict]:
    """silver.labels rows → (address, label_score, sources, seed_source) of wallets labelled at as_of."""
    labelled = risk.wallet_labels(
        label_rows, ts_us=risk.as_of_ts_us(as_of), seed_labels=seed_labels
    )
    return [
        {
            "address": a,
            "label_score": v["label_score"],
            "sources": v["sources"],
            "seed_source": v["seed_source"],
        }
        for a, v in sorted(labelled.items())
    ]


def export_redis(redis_client, rows, exchanges: dict[str, str]) -> dict:
    pipe = redis_client.pipeline(transaction=False)
    n = 0
    for row in rows:
        pipe.set(
            risk.redis_risk_key(row["address"]),
            risk.redis_risk_value(row),
            ex=risk.REDIS_TTL_SECONDS,
        )
        n += 1
        if n % EXPORT_BATCH == 0:
            pipe.execute()
    for address, exchange in sorted(exchanges.items()):
        pipe.set(risk.redis_exchange_key(address), exchange)
    pipe.execute()
    return {"wallet_risk": n, "exchange_wallet": len(exchanges)}


def export_mongo(collection, rows, computed_at_ts_us: int) -> dict:
    """Upsert this run's wallets, then delete the ones an earlier run wrote and this run no longer rates as risky."""
    from pymongo import ReplaceOne

    ops, n = [], 0
    for row in rows:
        doc = risk.contract_record(row)
        ops.append(ReplaceOne({"_id": doc["address"]}, {"_id": doc["address"], **doc}, upsert=True))
        if len(ops) >= EXPORT_BATCH:
            n += len(ops)
            collection.bulk_write(ops, ordered=False)
            ops = []
    if ops:
        n += len(ops)
        collection.bulk_write(ops, ordered=False)
    stale = collection.delete_many({"computed_at_ts_us": {"$ne": computed_at_ts_us}})
    return {"upserted": n, "deleted": stale.deleted_count}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="wallet graph → gold.wallet_edges, gold.wallet_risk"
    )
    parser.add_argument("--date", required=True, help="as_of day YYYY-MM-DD (last on-chain day)")
    parser.add_argument("--no-export", action="store_true", help="skip Redis/Mongo")
    args = parser.parse_args(argv)
    as_of = date.fromisoformat(args.date).isoformat()

    from pyspark.sql import functions as sf

    started = time.monotonic()
    cfg = load_config()
    gcfg = cfg["graph"]
    catalog = cfg["iceberg"]["catalog_name"]
    days = risk.window_days(as_of, int(gcfg["window_days"]))
    spark = get_spark("cg-wallet-graph", cfg)

    transfers = spark.table(f"{catalog}.silver.onchain_transfers").where(
        day_predicate("block_ts", days)
    )
    edges = spark_graph.wallet_edges(transfers).persist()
    edges.withColumn("as_of_date", sf.to_date(sf.lit(as_of))).writeTo(
        f"{catalog}.gold.wallet_edges"
    ).overwritePartitions()

    label_rows = [
        r.asDict()
        for r in spark.table(f"{catalog}.silver.labels")
        .where(sf.col("entity_type") == "wallet")
        .collect()
    ]
    labelled = spark.createDataFrame(
        labelled_rows(label_rows, as_of=as_of, seed_labels=gcfg["seed_labels"]), LABELLED_SCHEMA
    )
    exchanges = risk.exchange_wallets()
    ex_df = spark.createDataFrame(sorted(exchanges.items()), "address string, exchange string")
    computed_at = now_us()
    wallet_risk = spark_graph.wallet_risk(
        edges, labelled, ex_df, as_of=as_of, graph_cfg=gcfg, computed_at_ts_us=computed_at
    ).persist()
    wallet_risk.writeTo(f"{catalog}.gold.wallet_risk").overwritePartitions()

    min_redis = float(gcfg["redis_min_risk"])
    summary = wallet_risk.agg(
        sf.count("*").alias("wallets"),
        sf.sum((sf.size("label_sources") > 0).cast("long")).alias("labelled"),
        sf.sum((sf.col("taint_score") > 0).cast("long")).alias("tainted"),
        sf.sum((sf.col("risk_score") >= min_redis).cast("long")).alias("risky"),
        sf.max("hops_to_nearest_bad").alias("max_hops_seen"),
    ).first()
    exported = {}
    if not args.no_export:
        import redis
        from pymongo import MongoClient

        risky = wallet_risk.where(sf.col("risk_score") >= min_redis)
        exported = export_redis(
            redis.Redis.from_url(cfg["redis"]["url"]),
            (r.asDict() for r in risky.toLocalIterator()),
            exchanges,
        )
        mongo_rows = wallet_risk.where(sf.col("risk_score") >= float(gcfg["mongo_min_risk"]))
        client = MongoClient(cfg["mongo"]["uri"])
        exported["mongo"] = export_mongo(
            client[cfg["mongo"]["db"]]["wallet_risk"],
            (r.asDict() for r in mongo_rows.toLocalIterator()),
            computed_at,
        )
        client.close()
    log_kv(
        log,
        logging.INFO,
        "wallet graph merged",
        job="wallet_graph",
        as_of=as_of,
        days=days,
        edges=edges.count(),
        seeds=labelled.where(sf.col("label_score") > 0).count(),
        exchange_wallets=len(exchanges),
        rows_in=transfers.count(),
        rows_out=summary["wallets"],
        rows_rejected=0,
        summary=summary.asDict(),
        exported=exported,
        duration_s=round(time.monotonic() - started, 1),
    )
    wallet_risk.unpersist()
    edges.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
