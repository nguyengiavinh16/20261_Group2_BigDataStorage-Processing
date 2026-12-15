"""Entry point: python -m collectors.main --source binance [--metrics-port 9108] [--stdout]

Reads config (CG_PROFILE), resolves the watchlist to native symbols (or tracked ERC-20 contracts),
and publishes RawEnvelope v1 records to raw.* topics (or stdout for quick testing).
"""

import argparse
import asyncio
import json

from prometheus_client import start_http_server

from collectors.binance import BinanceCollector
from collectors.binance_depth import BinanceDepthCollector
from collectors.coinbase import CoinbaseCollector
from collectors.eth_rpc import EthRpcCollector
from collectors.kraken import KrakenCollector
from collectors.okx import OkxCollector
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic
from cryptoguard_common.reference import native_symbols, token_registry

ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"

COLLECTORS = {
    "binance": BinanceCollector,
    "binance_depth": BinanceDepthCollector,
    "okx": OkxCollector,
    "coinbase": CoinbaseCollector,
    "kraken": KrakenCollector,
    "eth_rpc": EthRpcCollector,
}


def kafka_sink(cfg: dict):
    from confluent_kafka import Producer

    pcfg = cfg["kafka"]["producer"]
    producer = Producer(
        {
            "bootstrap.servers": cfg["kafka"]["bootstrap_servers"],
            "acks": pcfg["acks"],
            "enable.idempotence": pcfg["enable_idempotence"],
            "linger.ms": pcfg["linger_ms"],
            "compression.type": pcfg["compression_type"],
        }
    )

    def sink(topic_name: str, key: str | None, envelope: dict) -> None:
        payload = json.dumps(envelope, separators=(",", ":"))
        while True:
            try:
                producer.produce(topic_name, key=key, value=payload)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)

    return producer, sink


def stdout_sink(topic_name: str, key: str | None, envelope: dict) -> None:
    print(json.dumps({"topic": topic_name, "key": key, "envelope": envelope}, ensure_ascii=False))


def _resolve_target(source: str, cfg: dict, symbols_override: str | None) -> tuple[dict, list[str], str]:
    if source == "eth_rpc":
        topic_name = "raw.eth.transfers.v1"
        topic(topic_name)
        if symbols_override:
            symbols = [s.strip().lower() for s in symbols_override.split(",") if s.strip()]
        else:
            symbols = sorted(
                addr
                for addr, info in token_registry().items()
                if info.tracked and addr != ZERO_ADDRESS
            )
        return cfg["ethereum"], symbols, topic_name

    if source == "binance_depth":
        topic_name = "raw.depth.binance.v1"
        topic(topic_name)
        symbols = (
            [s.strip().upper() for s in symbols_override.split(",") if s.strip()]
            if symbols_override
            else native_symbols("binance", cfg["symbols"]["watchlist"])
        )
        return cfg["exchanges"]["binance"], symbols, topic_name

    topic_name = f"raw.trades.{source}.v1"
    topic(topic_name)
    symbols = (
        [s.strip() for s in symbols_override.split(",") if s.strip()]
        if symbols_override
        else native_symbols(source, cfg["symbols"]["watchlist"])
    )
    return cfg["exchanges"][source], symbols, topic_name


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=sorted(COLLECTORS), required=True)
    parser.add_argument("--metrics-port", type=int, default=9108)
    parser.add_argument("--stdout", action="store_true", help="Print RawEnvelopes to stdout instead of Kafka")
    parser.add_argument("--duration-seconds", type=float, default=None, help="Stop automatically after N seconds")
    parser.add_argument("--symbols", type=str, default=None, help="Comma-separated native symbols / addresses")
    args = parser.parse_args(argv)

    cfg = load_config()
    source_cfg, symbols, topic_name = _resolve_target(args.source, cfg, args.symbols)
    if not symbols:
        raise SystemExit(
            f"no symbols/contracts for {args.source}: extend contracts/reference/symbol_map.csv or token_registry.csv"
        )

    if not args.stdout:
        start_http_server(args.metrics_port)

    producer = None
    if args.stdout:
        sink = stdout_sink
    else:
        producer, sink = kafka_sink(cfg)
    collector = COLLECTORS[args.source](source_cfg, symbols, sink, topic_name)
    try:
        asyncio.run(collector.run_forever(duration_seconds=args.duration_seconds))
    finally:
        if producer is not None:
            producer.flush(10.0)


if __name__ == "__main__":
    main()
