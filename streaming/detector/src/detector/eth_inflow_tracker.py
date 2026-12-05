"""On-chain -> Off-chain bridge: canonical.onchain_transfers.v1 -> Redis inflow:risky:{exchange}."""

from __future__ import annotations

import argparse
import csv
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.kafka_io import is_real_error, make_consumer
from cryptoguard_common.log import get_logger
from cryptoguard_common.metrics import Counter, start_metrics_server
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.timeutil import now_us

log = get_logger("detector.eth_inflow_tracker")

INFLOW_EVENTS_TOTAL = Counter(
    "cg_eth_inflow_risky_total",
    "Risky deposits into known exchange wallets",
    ["exchange", "action"],
)


def load_exchange_wallet_map(csv_path: str | Path | None = None) -> dict[str, str]:
    path = Path(csv_path) if csv_path else contracts_dir() / "reference" / "exchange_wallets.csv"
    mapping: dict[str, str] = {}
    if not path.exists():
        return mapping
    with path.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            addr = str(row.get("address") or "").strip().lower()
            ex = str(row.get("exchange") or "").strip().lower()
            if addr and ex:
                mapping[addr] = ex
    return mapping


class EthInflowTracker:
    """Detect risky wallet deposits into exchange deposit addresses and write Redis ZSET."""

    def __init__(
        self,
        exchange_wallets: Mapping[str, str],
        redis_client: Any,
        min_risk_score: float = 0.3,
        min_usd: float = 100.0,
        retention_us: int = 2 * 3600 * 1_000_000,
    ) -> None:
        self.exchange_wallets = {k.lower(): v.lower() for k, v in exchange_wallets.items()}
        self.redis = redis_client
        self.min_risk_score = float(min_risk_score)
        self.min_usd = float(min_usd)
        self.retention_us = int(retention_us)

    def _lookup_wallet_risk(self, address: str) -> float:
        raw = self.redis.hget(f"wallet_risk:{address}", "risk_score")
        if raw is None:
            raw = self.redis.hget(f"wallet_risk:{address}", "score")
        if raw is None:
            return 0.0
        try:
            return float(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
        except (TypeError, ValueError):
            return 0.0

    def process_transfer(self, transfer: Mapping[str, Any]) -> str | None:
        to_addr = str(transfer.get("to_address") or "").strip().lower()
        from_addr = str(transfer.get("from_address") or "").strip().lower()
        exchange = self.exchange_wallets.get(to_addr)
        if not exchange or not from_addr:
            return None

        tx_hash = str(transfer.get("tx_hash") or transfer.get("event_id") or "").strip().lower()
        zset_key = f"inflow:risky:{exchange}"

        if transfer.get("status") == "reorged" or transfer.get("removed"):
            for raw_member in self.redis.zrange(zset_key, 0, -1) or []:
                text = raw_member.decode("utf-8") if isinstance(raw_member, bytes) else str(raw_member)
                try:
                    obj = json.loads(text)
                except json.JSONDecodeError:
                    continue
                if str(obj.get("tx_hash") or "").lower() == tx_hash:
                    self.redis.zrem(zset_key, raw_member)
                    INFLOW_EVENTS_TOTAL.labels(exchange=exchange, action="retract").inc()
            return exchange

        amount_usd = transfer.get("amount_usd")
        if amount_usd is None and str(transfer.get("token_symbol") or "").upper() in {
            "USDT",
            "USDC",
            "DAI",
            "FDUSD",
        }:
            amount_usd = transfer.get("amount")
        usd = float(amount_usd or 0.0)
        if usd < self.min_usd:
            return None

        risk = self._lookup_wallet_risk(from_addr)
        if risk < self.min_risk_score:
            return None

        ts_us = int(transfer.get("block_ts_us") or now_us())
        member = json.dumps(
            {
                "address": from_addr,
                "to_address": to_addr,
                "usd": round(usd, 2),
                "risk": round(risk, 4),
                "tx_hash": tx_hash,
                "token_symbol": str(transfer.get("token_symbol") or ""),
            },
            ensure_ascii=False,
            separators=(",", ":"),
        )
        self.redis.zadd(zset_key, {member: ts_us})
        self.redis.zremrangebyscore(zset_key, "-inf", ts_us - self.retention_us)
        INFLOW_EVENTS_TOTAL.labels(exchange=exchange, action="add").inc()
        return exchange


def main() -> None:
    import redis  # type: ignore[import-untyped]

    parser = argparse.ArgumentParser(description="Bridge canonical.onchain_transfers.v1 to Redis risky inflows.")
    parser.add_argument("--metrics-port", type=int, default=9109)
    parser.add_argument("--from-beginning", action="store_true")
    args = parser.parse_args()

    cfg = load_config()
    start_metrics_server(args.metrics_port)
    r = redis.Redis.from_url(cfg["redis"]["url"], decode_responses=True)
    tracker = EthInflowTracker(load_exchange_wallet_map(), r)
    consumer = make_consumer(
        "cg-eth-inflow-tracker",
        ["canonical.onchain_transfers.v1"],
        from_beginning=args.from_beginning,
        cfg=cfg,
    )
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                if msg and is_real_error(msg.error()):
                    log.error("kafka error: %s", msg.error())
                continue
            tracker.process_transfer(json.loads(msg.value()))
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
