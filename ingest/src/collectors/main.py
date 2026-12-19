"""Entry point: python -m collectors.main --source binance [--metrics-port 9108] [--stdout]

Reads config (CG_PROFILE), resolves the watchlist to native symbols (or tracked ERC-20 contracts),
and publishes RawEnvelope v1 records to raw.* topics (or stdout for quick testing).
"""

import argparse
import asyncio
import json

from prometheus_client import start_http_server

from collectors.base import DELIVERY_ERRORS
from collectors.binance import BinanceCollector
from collectors.binance_depth import BinanceDepthCollector
from collectors.coinbase import CoinbaseCollector
from collectors.eth_rpc import EthRpcCollector
from collectors.kraken import KrakenCollector
from collectors.okx import OkxCollector
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic
from cryptoguard_common.log import get_logger
from cryptoguard_common.reference import USD_QUOTES, native_symbols, symbol_map, token_registry

ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"

COLLECTORS = {
    "binance": BinanceCollector,
    "binance_depth": BinanceDepthCollector,
    "okx": OkxCollector,
    "coinbase": CoinbaseCollector,
    "kraken": KrakenCollector,
    "eth_rpc": EthRpcCollector,
}


def kafka_sink(cfg: dict, source: str = "collector"):
    from confluent_kafka import Producer

    log = get_logger(f"collector.{source}")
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

    def _on_delivery(err, msg) -> None:
        if err is not None:
            DELIVERY_ERRORS.labels(source).inc()
            t_name = msg.topic() if msg is not None else "?"
            log.error(f"kafka delivery failed topic={t_name}: {err}")

    async def sink(topic_name: str, key: str | None, envelope: dict) -> None:
        payload = json.dumps(envelope, separators=(",", ":"))
        while True:
            try:
                producer.produce(topic_name, key=key, value=payload, on_delivery=_on_delivery)
                break
            except BufferError:
                producer.poll(0)
                await asyncio.sleep(0.05)
        producer.poll(0)

    return producer, sink


def stdout_sink(topic_name: str, key: str | None, envelope: dict) -> None:
    print(json.dumps({"topic": topic_name, "key": key, "envelope": envelope}, ensure_ascii=False))


def _resolve_target(
    source: str,
    cfg: dict,
    symbols_override: str | None,
    *,
    require_registered_topic: bool = True,
) -> tuple[dict, list[str], str]:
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
        try:
            topic(topic_name)
        except KeyError as exc:
            if require_registered_topic:
                raise KeyError(
                    f"topic {topic_name!r} is not in contracts/kafka-topics.yaml; "
                    "open a contracts PR to register it (or pass --allow-unregistered-topic)"
                ) from exc
            get_logger("collector.binance_depth").warning(
                f"topic {topic_name!r} is not yet registered in contracts/kafka-topics.yaml"
            )
        exchange = "binance"
        watchlist = cfg["symbols"]["watchlist"]
        if symbols_override:
            symbols = [s.strip().upper() for s in symbols_override.split(",") if s.strip()]
        else:
            symbols = native_symbols(exchange, watchlist)
            if not symbols and watchlist:
                bases = {sym.split("-", 1)[0].upper() for sym in watchlist if "-" in sym}
                symbols = sorted(
                    native
                    for (ex, native), info in symbol_map().items()
                    if ex == exchange and info.base in bases and info.quote in USD_QUOTES
                )
        return dict(cfg["exchanges"][exchange]), symbols, topic_name

    topic_name = f"raw.trades.{source}.v1"
    topic(topic_name)
    watchlist = cfg["symbols"]["watchlist"]
    if symbols_override:
        symbols = [s.strip() for s in symbols_override.split(",") if s.strip()]
    else:
        symbols = native_symbols(source, watchlist)
        if not symbols and watchlist:
            bases = {sym.split("-", 1)[0].upper() for sym in watchlist if "-" in sym}
            symbols = sorted(
                native
                for (ex, native), info in symbol_map().items()
                if ex == source and info.base in bases and info.quote in USD_QUOTES
            )
            if symbols:
                get_logger(f"collector.{source}").info(
                    f"no exact watchlist match for {watchlist}; using USD pairs {symbols}"
                )
    return cfg["exchanges"][source], symbols, topic_name


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=sorted(COLLECTORS), required=True)
    parser.add_argument("--metrics-port", type=int, default=9108)
    parser.add_argument(
        "--stdout", action="store_true", help="Print RawEnvelopes to stdout instead of Kafka"
    )
    parser.add_argument(
        "--duration-seconds", type=float, default=None, help="Stop automatically after N seconds"
    )
    parser.add_argument(
        "--symbols", type=str, default=None, help="Comma-separated native symbols / addresses"
    )
    parser.add_argument(
        "--depth-stream",
        type=str,
        default=None,
        help="Binance depth stream suffix (e.g. depth20@1000ms or depth@100ms)",
    )
    parser.add_argument(
        "--allow-unregistered-topic",
        action="store_true",
        help="Allow running binance_depth before raw.depth.binance.v1 is registered in contracts",
    )
    args = parser.parse_args(argv)

    cfg = load_config()
    require_topic = not (args.stdout or args.allow_unregistered_topic)
    source_cfg, symbols, topic_name = _resolve_target(
        args.source, cfg, args.symbols, require_registered_topic=require_topic
    )
    if args.source == "binance_depth" and args.depth_stream:
        source_cfg = dict(source_cfg)
        source_cfg["depth_stream"] = args.depth_stream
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
        producer, sink = kafka_sink(cfg, args.source)
    collector = COLLECTORS[args.source](source_cfg, symbols, sink, topic_name)
    try:
        asyncio.run(collector.run_forever(duration_seconds=args.duration_seconds))
    finally:
        if producer is not None:
            producer.flush(10.0)


if __name__ == "__main__":
    main()
