"""Redis & MongoDB export helpers for Gold batch jobs (BAT-05 / BAT-09 / BAT-13).

Redis key contract (docs/data-contracts.md §4):
- baseline:<symbol>:<exchange>:<hour_of_day>  -> JSON {mean_volume_usd, std_volume_usd, n_windows, as_of_date} (TTL 3d)
- wallet_risk:<address>                       -> WalletRisk v1 JSON for risk_score >= 0.1 (TTL 3d)
- exchange_wallet:<address>                   -> exchange name (no TTL)

MongoDB collection contract:
- wallet_risk: WalletRisk v1 documents keyed by _id = address
"""

from __future__ import annotations

import argparse
import csv
import json
import math
from collections.abc import Iterable, Mapping
from datetime import date, datetime
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.log import get_logger
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.timeutil import US_PER_SECOND, UTC

log = get_logger("cg_batch.exports")

BASELINE_TTL_SECONDS = 3 * 24 * 3600
WALLET_RISK_TTL_SECONDS = 3 * 24 * 3600
WALLET_RISK_MIN_EXPORT = 0.1


def hour_of_day(ts_us: int) -> int:
    """Return unpadded UTC hour (0..23) matching detector/baseline.py."""
    return datetime.fromtimestamp(int(ts_us) // US_PER_SECOND, tz=UTC).hour


def redis_baseline_key(symbol: str, exchange: str, hour: int) -> str:
    return f"baseline:{symbol}:{exchange}:{int(hour)}"


def redis_wallet_risk_key(address: str) -> str:
    return f"wallet_risk:{address.strip().lower()}"


def redis_exchange_wallet_key(address: str) -> str:
    return f"exchange_wallet:{address.strip().lower()}"


def _is_finite_num(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val))


def redis_baseline_payload(row: Mapping[str, Any]) -> str:
    """Serialize a baseline row for Redis, validating finiteness and schema fields."""
    mean = row.get("mean_volume_usd")
    std = row.get("std_volume_usd")
    n_win = row.get("n_windows")
    as_of = str(row.get("as_of_date", ""))
    if not _is_finite_num(mean) or float(mean) <= 0:
        raise ValueError(f"baseline mean_volume_usd must be finite > 0, got {mean!r}")
    if not _is_finite_num(std) or float(std) < 0:
        raise ValueError(f"baseline std_volume_usd must be finite >= 0, got {std!r}")
    if isinstance(n_win, bool) or not isinstance(n_win, int) or n_win < 0:
        raise ValueError(f"baseline n_windows must be non-negative int, got {n_win!r}")
    date.fromisoformat(as_of)
    return json.dumps(
        {
            "mean_volume_usd": float(mean),
            "std_volume_usd": float(std),
            "n_windows": int(n_win),
            "as_of_date": as_of,
        },
        separators=(",", ":"),
    )


def load_exchange_wallets(chain: str = "eth") -> dict[str, str]:
    """Load contracts/reference/exchange_wallets.csv -> {lowercase_address: exchange}."""
    path = contracts_dir() / "reference" / "exchange_wallets.csv"
    result: dict[str, str] = {}
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if (row.get("chain") or "").strip().lower() != chain.lower():
                continue
            addr = (row.get("address") or "").strip().lower()
            ex = (row.get("exchange") or "").strip().lower()
            if addr and ex:
                result[addr] = ex
    return result


def export_baselines_to_redis(
    baselines: Iterable[Mapping[str, Any]],
    redis_client: Any,
    *,
    ttl_seconds: int = BASELINE_TTL_SECONDS,
) -> int:
    """Write baseline:<symbol>:<exchange>:<hour> entries to Redis with TTL."""
    written = 0
    for row in baselines:
        try:
            payload = redis_baseline_payload(row)
        except ValueError:
            continue
        key = redis_baseline_key(str(row["symbol"]), str(row["exchange"]), int(row["hour_of_day"]))
        redis_client.set(key, payload, ex=ttl_seconds)
        written += 1
    return written


def export_wallet_risk_to_redis(
    wallet_risks: Iterable[Mapping[str, Any]],
    redis_client: Any,
    *,
    min_risk: float = WALLET_RISK_MIN_EXPORT,
    ttl_seconds: int = WALLET_RISK_TTL_SECONDS,
) -> int:
    """Validate WalletRisk v1 records and export those with risk_score >= min_risk to Redis."""
    written = 0
    for rec in wallet_risks:
        doc = dict(rec)
        validate(doc, "wallet_risk.v1")
        if float(doc["risk_score"]) < min_risk:
            continue
        key = redis_wallet_risk_key(doc["address"])
        redis_client.set(key, json.dumps(doc, separators=(",", ":")), ex=ttl_seconds)
        written += 1
    return written


def export_exchange_wallets_to_redis(
    exchange_map: Mapping[str, str],
    redis_client: Any,
) -> int:
    """Write exchange_wallet:<address> -> <exchange> with no expiration."""
    written = 0
    for addr, exchange in exchange_map.items():
        clean_addr = addr.strip().lower()
        clean_ex = exchange.strip().lower()
        if not clean_addr or not clean_ex:
            continue
        redis_client.set(redis_exchange_wallet_key(clean_addr), clean_ex)
        written += 1
    return written


def export_wallet_risk_to_mongo(
    wallet_risks: Iterable[Mapping[str, Any]],
    collection: Any,
) -> int:
    """Validate WalletRisk v1 records and upsert idempotently into MongoDB (_id = address)."""
    written = 0
    for rec in wallet_risks:
        doc = dict(rec)
        validate(doc, "wallet_risk.v1")
        addr = doc["address"]
        mongo_doc = {**doc, "_id": addr}
        collection.replace_one({"_id": addr}, mongo_doc, upsert=True)
        written += 1
    return written


def get_redis_client(cfg: dict[str, Any] | None = None):
    import redis

    c = cfg or load_config()
    return redis.Redis.from_url(c["redis"]["url"], decode_responses=True)


def get_mongo_collection(name: str, cfg: dict[str, Any] | None = None):
    from pymongo import MongoClient

    c = cfg or load_config()
    client = MongoClient(c["mongo"]["uri"])
    return client[c["mongo"]["db"]][name]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Export CryptoGuard reference tables to Redis")
    parser.add_argument(
        "--exchange-wallets",
        action="store_true",
        help="Export contracts/reference/exchange_wallets.csv to Redis (BAT-13)",
    )
    args = parser.parse_args(argv)
    if not args.exchange_wallets:
        parser.error("Specify --exchange-wallets")

    cfg = load_config()
    rc = get_redis_client(cfg)
    count = export_exchange_wallets_to_redis(load_exchange_wallets(), rc)
    log.info(f"exported {count} exchange_wallet keys to Redis")


if __name__ == "__main__":
    main()
