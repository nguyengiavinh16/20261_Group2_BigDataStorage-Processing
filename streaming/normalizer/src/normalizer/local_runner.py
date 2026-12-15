"""Pure-Python Kafka normalizer runner (laptop dev alternative to PyFlink)."""

from __future__ import annotations

import argparse
import json
import signal

from prometheus_client import start_http_server

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic
from cryptoguard_common.log import get_logger
from normalizer.normalize import NormalizerPipeline


def _produce_retry(producer, topic_name: str, key: str, payload: dict) -> None:
    encoded = json.dumps(payload, separators=(",", ":"))
    while True:
        try:
            producer.produce(topic_name, key=key, value=encoded)
            break
        except BufferError:
            producer.poll(0.1)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run pure-Python stream normalizer on Kafka")
    parser.add_argument("--group-id", type=str, default="cg-normalizer-local")
    parser.add_argument("--with-eth", action="store_true", help="Also consume raw.eth.transfers.v1")
    parser.add_argument(
        "--from-beginning",
        action="store_true",
        default=True,
        help="Reset new consumer groups to earliest offset (default)",
    )
    parser.add_argument(
        "--from-latest",
        action="store_true",
        help="Reset new consumer groups to latest offset instead of earliest",
    )
    parser.add_argument("--metrics-port", type=int, default=9109)
    args = parser.parse_args(argv)

    from confluent_kafka import Consumer, KafkaError, Producer

    cfg = load_config()
    log = get_logger("normalizer.local")
    if args.metrics_port > 0:
        start_http_server(args.metrics_port)

    raw_topics = [f"raw.trades.{ex}.v1" for ex in cfg["exchanges"]["enabled"]]
    if args.with_eth:
        raw_topics.append("raw.eth.transfers.v1")
    for t in raw_topics:
        topic(t)

    out_trades = "canonical.trades.v1"
    out_onchain = "canonical.onchain_transfers.v1"
    out_dlq = "dlq.normalizer.v1"
    for t in (out_trades, out_onchain, out_dlq):
        topic(t)

    consumer = Consumer(
        {
            "bootstrap.servers": cfg["kafka"]["bootstrap_servers"],
            "group.id": args.group_id,
            "auto.offset.reset": "latest" if args.from_latest else "earliest",
            "enable.auto.commit": True,
        }
    )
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

    running = True

    def _stop(_sig, _frame) -> None:
        nonlocal running
        running = False

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            signal.signal(sig, _stop)

    pipeline = NormalizerPipeline(
        required_confirmations=int(cfg["ethereum"].get("confirmations", 12))
    )
    consumer.subscribe(raw_topics)
    log.info(f"normalizer.local subscribed={raw_topics}")

    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            err = msg.error()
            if err:
                if err.code() != KafkaError._PARTITION_EOF:
                    log.error(f"kafka error: {err}")
                continue
            raw_val = msg.value().decode("utf-8", errors="replace") if msg.value() is not None else ""
            raw_key = msg.key().decode("utf-8", errors="replace") if msg.key() is not None else None

            if msg.topic() == "raw.eth.transfers.v1":
                transfers, dlqs = pipeline.process_onchain_raw(
                    raw_val,
                    source_topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    key=raw_key,
                )
                for tr in transfers:
                    _produce_retry(producer, out_onchain, tr["token_address"], tr)
            else:
                trades, dlqs = pipeline.process_trade_raw(
                    raw_val,
                    source_topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    key=raw_key,
                )
                for tr in trades:
                    _produce_retry(producer, out_trades, tr["symbol"], tr)
            for d in dlqs:
                _produce_retry(producer, out_dlq, d["source_topic"], d)
            producer.poll(0)
    finally:
        producer.flush(10.0)
        consumer.close()
        log.info("normalizer.local stopped cleanly")


if __name__ == "__main__":
    main()
