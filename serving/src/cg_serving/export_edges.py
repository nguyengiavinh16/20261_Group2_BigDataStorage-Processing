"""gold.wallet_edges → Mongo `wallet_edges` for GET /wallets/{address}/graph (MLS-07). Needs Spark.

    PYTHONPATH=batch/src:serving/src python -m cg_serving.export_edges --date 2026-11-20

Run after cg_batch.jobs.wallet_graph for the same date. Only edges between wallets with
risk_score >= graph.mongo_min_risk are copied (the set that R4 exports to `wallet_risk`).
"""

import argparse
from datetime import date

from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config

BATCH = 1_000


def edge_doc(row: dict, as_of: str) -> dict:
    key = f"{as_of}|{row['src']}|{row['dst']}|{row['token_symbol']}"
    return {
        "_id": key,
        "src": row["src"],
        "dst": row["dst"],
        "token_symbol": row["token_symbol"],
        "total_usd": row["total_usd"],
        "as_of_date": as_of,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="export wallet edges to Mongo")
    parser.add_argument("--date", required=True, help="as_of day YYYY-MM-DD")
    args = parser.parse_args()
    as_of = date.fromisoformat(args.date).isoformat()

    from pymongo import MongoClient, ReplaceOne
    from pyspark.sql import functions as sf

    cfg = load_config()
    catalog = cfg["iceberg"]["catalog_name"]
    spark = get_spark("cg-export-edges", cfg)
    day = sf.col("as_of_date") == sf.to_date(sf.lit(as_of))
    risky = (
        spark.table(f"{catalog}.gold.wallet_risk")
        .where(day & (sf.col("risk_score") >= float(cfg["graph"]["mongo_min_risk"])))
        .select("address")
    )
    edges = (
        spark.table(f"{catalog}.gold.wallet_edges")
        .where(day)
        .join(risky.withColumnRenamed("address", "src"), "src", "left_semi")
        .join(risky.withColumnRenamed("address", "dst"), "dst", "left_semi")
    )
    client = MongoClient(cfg["mongo"]["uri"])
    collection = client[cfg["mongo"]["db"]]["wallet_edges"]
    ops, n = [], 0
    for row in edges.toLocalIterator():
        doc = edge_doc(row.asDict(), as_of)
        ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        n += 1
        if len(ops) >= BATCH:
            collection.bulk_write(ops, ordered=False)
            ops = []
    if ops:
        collection.bulk_write(ops, ordered=False)
    print(f"exported {n} edges for {as_of}")
    client.close()
    spark.stop()


if __name__ == "__main__":
    main()
