"""Shared Kafka producer/consumer helpers backed by cryptoguard_common.config."""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Iterable
from typing import Any

from cryptoguard_common.config import load_config

log = logging.getLogger(__name__)


def _require_confluent_kafka() -> tuple[Any, Any, Any]:
    try:
        from confluent_kafka import Consumer, KafkaError, Producer  # type: ignore[import-untyped]
    except ImportError as exc:  # pragma: no cover - runtime dependency
        raise RuntimeError("confluent-kafka is required for Kafka I/O") from exc
    return Consumer, KafkaError, Producer


def dumps_json(obj: Any) -> bytes:
    if hasattr(obj, "to_dict"):
        obj = obj.to_dict()
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def loads_json(data: bytes | str) -> dict[str, Any]:
    return json.loads(data)


def make_producer(cfg: dict[str, Any] | None = None, **overrides: Any) -> Any:
    _, _, Producer = _require_confluent_kafka()
    cfg = cfg or load_config()
    kcfg = cfg.get("kafka", {})
    pcfg = kcfg.get("producer", {})
    conf: dict[str, Any] = {
        "bootstrap.servers": kcfg.get("bootstrap_servers", "localhost:32100"),
        "client.id": os.environ.get("KAFKA_CLIENT_ID", "cryptoguard"),
        "acks": pcfg.get("acks", "all"),
        "enable.idempotence": pcfg.get("enable_idempotence", True),
        "linger.ms": pcfg.get("linger_ms", 20),
        "compression.type": pcfg.get("compression_type", "lz4"),
        "queue.buffering.max.messages": 200_000,
    }
    conf.update(overrides)
    return Producer(conf)


def make_consumer(
    group_id: str,
    topics: Iterable[str],
    from_beginning: bool = False,
    cfg: dict[str, Any] | None = None,
    **overrides: Any,
) -> Any:
    Consumer, _, _ = _require_confluent_kafka()
    cfg = cfg or load_config()
    kcfg = cfg.get("kafka", {})
    client_id = os.environ.get("KAFKA_CLIENT_ID", "cryptoguard")
    conf: dict[str, Any] = {
        "bootstrap.servers": kcfg.get("bootstrap_servers", "localhost:32100"),
        "group.id": group_id,
        "client.id": f"{client_id}-{group_id}",
        "auto.offset.reset": "earliest" if from_beginning else "latest",
        "enable.auto.commit": True,
    }
    conf.update(overrides)
    consumer = Consumer(conf)
    consumer.subscribe(list(topics))
    return consumer


def _delivery_report(err: Any, msg: Any) -> None:
    if err is not None:
        log.error("Kafka delivery failed topic=%s: %s", msg.topic(), err)


def produce_json(producer: Any, topic: str, value: Any, key: str | None = None) -> None:
    """Serialize value as JSON and enqueue onto Kafka producer."""
    data = dumps_json(value)
    while True:
        try:
            producer.produce(
                topic,
                value=data,
                key=key.encode("utf-8") if key else None,
                on_delivery=_delivery_report,
            )
            break
        except BufferError:
            producer.poll(0.5)
    producer.poll(0)


def is_real_error(err: Any) -> bool:
    """Return True if err is a real Kafka error (ignoring partition EOF)."""
    if err is None:
        return False
    try:
        _, KafkaError, _ = _require_confluent_kafka()
        return err.code() != KafkaError._PARTITION_EOF
    except RuntimeError:
        return True
