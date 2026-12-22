"""R4's parquet export → Mongo, for the API and dashboard (no Spark, no Iceberg).

    PYTHONPATH=serving/src:libs/common/src python -m cg_serving.load_parquet \\
        --dir CryptoGuard_R4_data_2026-12-08/gold [--min-risk 0.01]

Loads two collections, with the same document shape as the live path:
  wallet_risk             gold/wallet_risk.parquet        only risk_score >= --min-risk (the repo keeps
                                                          only risky wallets in Mongo), _id = address
  symbol_features_recent  gold/symbol_features_1m.parquet _id as in sink_logic.feature_key

Every record is validated against its contract before it is written; a bad row stops the load.
Idempotent (replace by _id). `computed_at` (the 7-day TTL field) is set to the load time: the export
carries computed_at_ts_us of days ago, and Mongo would delete those rows within a minute.

wallet_edges is NOT loaded: Mongo keeps only edges between risky wallets, and in the 2026-12-08
export no edge touches a risky wallet, so the copy would be empty.
Run `python -m cg_serving.mongo_schema` first so the indexes exist.
"""

from __future__ import annotations

import argparse
import math
from datetime import datetime, timezone
from pathlib import Path

from cg_serving.sink_logic import feature_doc
from cryptoguard_common.contracts import validate

BATCH = 2_000


def _clean(value):
    """pandas/numpy value → plain JSON-able Python (NaN/NaT/NA → None, arrays → lists)."""
    if value is None:
        return None
    if isinstance(value, (list, tuple)) or getattr(value, "ndim", 0) > 0:  # list or numpy array
        return [_clean(v) for v in list(value)]
    if hasattr(value, "item"):  # numpy scalar
        value = value.item()
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    if hasattr(value, "isoformat"):  # datetime.date
        return value.isoformat()
    return value


def _int_or_none(value):
    return None if value is None else int(value)


def wallet_docs(df, min_risk: float):
    """WalletRisk v1 documents (validated) for wallets with risk_score >= min_risk."""
    for row in df[df["risk_score"] >= min_risk].to_dict("records"):
        rec = {k: _clean(v) for k, v in row.items()}
        for ts in ("first_seen_ts_us", "last_seen_ts_us", "hops_to_nearest_bad"):
            rec[ts] = _int_or_none(rec.get(ts))
        rec["schema_version"] = "1.0"
        validate(rec, "wallet_risk.v1")
        yield {**rec, "_id": rec["address"]}


def feature_docs(df, loaded_at: datetime):
    """symbol_features_1m.v1 documents (validated); computed_at = loaded_at so the TTL keeps them."""
    # Gold provenance (source: binance_vision | live, BAT-15) is not part of symbol_features_1m.v1
    for row in df.drop(columns=["window_start", "source"], errors="ignore").to_dict("records"):
        rec = {k: _clean(v) for k, v in row.items()}
        rec.update(schema_version="1.0", replay_run_id=None)
        validate(rec, "symbol_features_1m.v1")
        yield {**feature_doc(rec), "computed_at": loaded_at}


def write(collection, docs) -> int:
    from pymongo import ReplaceOne

    n, ops = 0, []
    for doc in docs:
        ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        if len(ops) >= BATCH:
            collection.bulk_write(ops, ordered=False)
            n, ops = n + len(ops), []
    if ops:
        collection.bulk_write(ops, ordered=False)
        n += len(ops)
    return n


def load(
    db, gold_dir: Path, *, min_risk: float, loaded_at: datetime | None = None
) -> dict[str, int]:
    import pandas as pd

    loaded_at = loaded_at or datetime.now(timezone.utc)
    wallets = pd.read_parquet(gold_dir / "wallet_risk.parquet")
    features = pd.read_parquet(gold_dir / "symbol_features_1m.parquet")
    counts = {
        "wallet_risk": write(db["wallet_risk"], wallet_docs(wallets, min_risk)),
        "symbol_features_recent": write(
            db["symbol_features_recent"], feature_docs(features, loaded_at)
        ),
    }
    quality = gold_dir / "data_quality_daily.parquet"
    if quality.exists():
        counts["data_quality_daily"] = write(
            db["data_quality_daily"], quality_docs(pd.read_parquet(quality))
        )
    return counts


def quality_docs(df):
    """Gold DDL rows, kept independently of Kafka contracts (R4 owns this table)."""
    for row in df.to_dict("records"):
        rec = {k: _clean(v) for k, v in row.items()}
        yield {**rec, "_id": f"{rec['dt']}|{rec['source']}"}


def main() -> None:  # pragma: no cover  (needs a real Mongo)
    from cg_serving.settings import settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dir", required=True, type=Path, help="the export's gold/ directory")
    parser.add_argument(
        "--min-risk",
        type=float,
        default=settings()["min_wallet_risk"],
        help="wallets below this are skipped",
    )
    args = parser.parse_args()

    from pymongo import MongoClient

    from cryptoguard_common.config import load_config

    cfg = load_config()
    client = MongoClient(cfg["mongo"]["uri"])
    counts = load(client[cfg["mongo"]["db"]], args.dir, min_risk=args.min_risk)
    print(counts)
    client.close()


if __name__ == "__main__":
    main()
