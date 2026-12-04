"""Publish made-up CGDEMO-USDT trades with known faults to canonical.trades.v1, to check BAT-15 end to end.

    PYTHONPATH=batch/src python -m cg_batch.tools.stream_demo [--trades 5000] [--late-after 150]

Local cluster only (needs confluent-kafka). Prints the counts the streaming job must report. CGDEMO is not a real
asset, so the rows never mix with real trades; remove them with
DELETE FROM cg.silver.trades WHERE symbol = 'CGDEMO-USDT' (same for gold.symbol_features_1m, stream_quality_1m).
"""

import argparse
import json
import random
import time

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic
from cryptoguard_common.timeutil import US_PER_SECOND, now_us

SYMBOL, NATIVE = "CGDEMO-USDT", "CGDEMOUSDT"
TOPIC = "canonical.trades.v1"


def trade(trade_id: int, event_ts_us: int, rng: random.Random) -> dict:
    price, qty = round(rng.uniform(0.9, 1.1), 4), round(rng.uniform(1, 100), 3)
    return {
        "schema_version": "1.0",
        "event_id": f"binance:{NATIVE}:{trade_id}",
        "exchange": "binance",
        "symbol": SYMBOL,
        "base": "CGDEMO",
        "quote": "USDT",
        "native_symbol": NATIVE,
        "trade_id": str(trade_id),
        "price": price,
        "qty": qty,
        "quote_qty": price * qty,
        "quote_qty_usd": price * qty,
        "taker_side": rng.choice(["buy", "sell"]),
        "event_ts_us": event_ts_us,
        "ingest_ts_us": event_ts_us + 50_000,
    }


def scenario(n: int, *, end_us: int, first_id: int, seed: int = 7) -> tuple[list, list, dict]:
    """(messages, late messages, expected counts): n trades over the 5 minutes before end_us, with ≈ 1 % duplicates,
    ≈ 1 % lost ids and neighbours out of order; 3 broken messages; 10 trades that arrive far too late."""
    rng = random.Random(seed)
    span = 300 * US_PER_SECOND
    trades = [trade(first_id + i, end_us - span + i * span // n, rng) for i in range(n)]
    late = rng.sample(trades[: n // 10], 10)  # of the first 30 seconds
    late_ids = {t["event_id"] for t in late}
    kept = [t for t in trades if t["event_id"] not in late_ids and rng.random() > 0.01]
    dups = rng.sample(kept, n // 100)
    sent = [json.dumps(t) for t in kept]
    for i in range(0, len(sent) - 1, 50):  # out of order
        sent[i], sent[i + 1] = sent[i + 1], sent[i]
    sent += [json.dumps(t) for t in dups]
    sent += [
        "{broken json",
        json.dumps(trades[0] | {"event_id": f"binance:{NATIVE}:0", "price": -1}),
        json.dumps(
            trades[0] | {"event_id": f"binance:{NATIVE}:1", "event_ts_us": end_us + span * 12}
        ),
    ]
    expected = {
        "messages": len(sent) + len(late),
        "silver_rows": len(kept) + len(late),
        "duplicates": len(dups),
        "quarantine": {"PARSE_ERROR": 1, "SCHEMA_ERROR": 1, "FUTURE_EVENT": 1},
        "late_trades": len(late),
        "volume_usd": round(sum(t["quote_qty_usd"] for t in [*kept, *late]), 6),
    }
    return sent, [json.dumps(t) for t in late], expected


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Publish faulty demo trades to local Kafka")
    parser.add_argument("--trades", type=int, default=5000)
    parser.add_argument("--late-after", type=int, default=0, help="seconds before the late trades")
    args = parser.parse_args(argv)

    from confluent_kafka import Producer

    cfg = load_config()
    if cfg["profile"] != "local":
        raise SystemExit("demo data is for the local profile only")
    now = now_us()
    sent, late, expected = scenario(
        args.trades, end_us=now, first_id=now // US_PER_SECOND * 1_000_000
    )
    producer = Producer({"bootstrap.servers": cfg["kafka"]["bootstrap_servers"]})
    name = topic(TOPIC)["name"]

    def publish(values: list[str]) -> None:
        for value in values:
            producer.produce(name, key=SYMBOL, value=value)
            producer.poll(0)
        if producer.flush(60):
            raise SystemExit("Kafka did not acknowledge every message")

    publish(sent)
    time.sleep(args.late_after)
    publish(late)
    print(json.dumps(expected))


if __name__ == "__main__":
    main()
