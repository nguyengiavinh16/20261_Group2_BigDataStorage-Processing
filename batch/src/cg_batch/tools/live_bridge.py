"""Temporary bridge raw.trades.<source>.v1 → canonical.trades.v1 + dlq.normalizer.v1, so live trades reach BAT-15
before R2's Flink normalizer (ING-06) runs. It calls R2's normalize_envelope unchanged and stops being needed the
day that job is deployed (same output topics). No dedup here: silver.trades MERGEs on event_id.

    PYTHONPATH=batch/src:streaming/normalizer/src python -m cg_batch.tools.live_bridge [--max-seconds 600]

Local cluster only (needs confluent-kafka, Kafka at kafka.bootstrap_servers). At-least-once: offsets are committed
after the batch is flushed, so a crash resends a few messages and the stream job's MERGE drops them.
"""

import argparse
import json
import time

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic
from normalizer.normalize import normalize_envelope

RAW_PATTERN = r"^raw\.trades\..*\.v1$"
CANONICAL, DLQ = "canonical.trades.v1", "dlq.normalizer.v1"


def route(value: str, *, source_topic: str, partition: int, offset: int, key: str | None):
    """One raw message → [(topic, key, record)]: trades keyed by symbol, DLQ records by source topic."""
    trades, dlq = normalize_envelope(
        value, source_topic=source_topic, partition=partition, offset=offset, key=key
    )
    return [(CANONICAL, t["symbol"], t) for t in trades] + [(DLQ, source_topic, d) for d in dlq]


def main() -> None:
    from confluent_kafka import Consumer, Producer

    parser = argparse.ArgumentParser()
    parser.add_argument("--group", default="cg-r4-live-bridge")
    parser.add_argument(
        "--max-seconds", type=float, default=None, help="stop after this long (default: run)"
    )
    args = parser.parse_args()

    cfg = load_config()
    topic(CANONICAL), topic(DLQ)  # fail fast if not in the registry
    kafka = cfg["kafka"]
    consumer = Consumer(
        {
            "bootstrap.servers": kafka["bootstrap_servers"],
            "group.id": args.group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    producer = Producer(
        {
            "bootstrap.servers": kafka["bootstrap_servers"],
            "acks": kafka["producer"]["acks"],
            "enable.idempotence": kafka["producer"]["enable_idempotence"],
            "linger.ms": kafka["producer"]["linger_ms"],
        }
    )
    consumer.subscribe([RAW_PATTERN])
    counts = {CANONICAL: 0, DLQ: 0, "raw": 0}
    started = last_log = time.monotonic()
    try:
        while args.max_seconds is None or time.monotonic() - started < args.max_seconds:
            msgs = consumer.consume(500, timeout=1.0)
            for m in msgs:
                if m.error():
                    print(f"consume error: {m.error()}", flush=True)
                    continue
                counts["raw"] += 1
                key = m.key().decode() if m.key() else None
                for out_topic, out_key, record in route(
                    m.value().decode(),
                    source_topic=m.topic(),
                    partition=m.partition(),
                    offset=m.offset(),
                    key=key,
                ):
                    producer.produce(
                        out_topic, key=out_key, value=json.dumps(record, separators=(",", ":"))
                    )
                    counts[out_topic] += 1
                producer.poll(0)
            if msgs:
                producer.flush()
                consumer.commit(asynchronous=False)
            if time.monotonic() - last_log >= 30:
                print(
                    f"bridge raw={counts['raw']} canonical={counts[CANONICAL]} dlq={counts[DLQ]}",
                    flush=True,
                )
                last_log = time.monotonic()
    finally:
        producer.flush()
        consumer.close()
        print(
            f"bridge stopped raw={counts['raw']} canonical={counts[CANONICAL]} dlq={counts[DLQ]}",
            flush=True,
        )


if __name__ == "__main__":
    main()
