"""Kafka -> S3/MinIO Bronze archiver (python -m archiver.bronze_sink).

Consumes raw.trades.*.v1 and canonical.trades.v1, batches JSON lines by (topic, hour_utc, partition),
uploads to s3://<bucket>/<bronze_prefix>/kafka/<topic>/date=YYYY-MM-DD/hour=HH/<ts>-<part>.jsonl,
and commits Kafka offsets only after S3 put_object succeeds (at-least-once).
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import time
from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.kafka_io import is_real_error, make_consumer
from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import epoch_to_us, iso_to_us, now_us

DEFAULT_SINK_TOPICS: tuple[str, ...] = (
    "raw.trades.binance.v1",
    "raw.trades.okx.v1",
    "raw.trades.coinbase.v1",
    "raw.trades.kraken.v1",
    "canonical.trades.v1",
)


def extract_record_ts_us(raw_bytes: bytes, fallback_us: int) -> int:
    """Extract UTC timestamp in microseconds from a JSON record for Bronze partitioning."""
    try:
        obj = json.loads(raw_bytes)
        if isinstance(obj, dict):
            for key in ("event_ts_us", "ingest_ts_us"):
                if obj.get(key) is not None:
                    return int(obj[key])
            for key in ("event_ts_ms", "ingest_ts_ms"):
                if obj.get(key) is not None:
                    return epoch_to_us(int(obj[key]))
            for key in ("event_ts", "ingest_ts"):
                if obj.get(key):
                    return iso_to_us(str(obj[key]))
    except Exception:  # noqa: BLE001
        pass
    return fallback_us


def build_bronze_s3_key(
    topic: str,
    record_ts_us: int,
    partition: int,
    flush_ts_us: int,
    bronze_prefix: str = "bronze",
) -> str:
    """Build S3 object key under `<bronze_prefix>/kafka/<topic>/date=YYYY-MM-DD/hour=HH/...`."""
    dt = datetime.fromtimestamp(record_ts_us / 1_000_000.0, tz=timezone.utc)
    date_part = dt.strftime("%Y-%m-%d")
    hour_part = dt.strftime("%H")
    prefix = bronze_prefix.strip("/")
    base = f"kafka/{topic}/date={date_part}/hour={hour_part}/{flush_ts_us}-{partition}.jsonl"
    return f"{prefix}/{base}" if prefix else base


def format_jsonl_payload(lines: Sequence[bytes | str]) -> bytes:
    """Normalize a list of JSON payloads into single-line JSONL bytes."""
    cleaned: list[str] = []
    for item in lines:
        text = item.decode("utf-8", errors="replace") if isinstance(item, bytes) else item
        one_line = text.strip()
        if "\n" in one_line or "\r" in one_line:
            try:
                one_line = json.dumps(json.loads(one_line), ensure_ascii=False, separators=(",", ":"))
            except json.JSONDecodeError:
                one_line = " ".join(one_line.splitlines())
        if one_line:
            cleaned.append(one_line)
    return ("\n".join(cleaned) + "\n").encode("utf-8") if cleaned else b""


def make_s3_client(cfg: dict[str, Any] | None = None) -> Any:
    import boto3

    cfg = cfg or load_config()
    scfg = cfg.get("storage", {})
    return boto3.client(
        "s3",
        endpoint_url=scfg.get("endpoint", "http://localhost:30900"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID")
        or os.environ.get("S3_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY")
        or os.environ.get("S3_SECRET_KEY", "minioadmin"),
        region_name=scfg.get("region", "us-east-1"),
    )


class BronzeSinkRunner:
    """Batch Kafka records into hourly JSONL files on S3/MinIO Bronze."""

    def __init__(
        self,
        sink_topics: Sequence[str] = DEFAULT_SINK_TOPICS,
        *,
        group_id: str = "bronze-sink",
        batch_size: int = 5_000,
        flush_interval_s: float = 30.0,
        from_beginning: bool = False,
        max_batches: int | None = None,
        s3_client: Any | None = None,
        cfg: dict[str, Any] | None = None,
    ) -> None:
        self.cfg = cfg or load_config()
        scfg = self.cfg.get("storage", {})
        self.bucket = scfg.get("bucket", "cg-lake")
        self.bronze_prefix = scfg.get("bronze_prefix", "bronze")
        self.log = get_logger("archiver.bronze_sink")
        self.sink_topics = list(sink_topics)
        self.group_id = group_id
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self.from_beginning = from_beginning
        self.max_batches = max_batches
        self.s3 = s3_client or make_s3_client(self.cfg)
        self._running = True
        self._buffers: dict[tuple[str, int, int], list[bytes]] = defaultdict(list)
        self._buffered_count = 0

    def stop(self) -> None:
        self._running = False

    def ingest_record(
        self, topic: str, partition: int, raw_value: bytes, fallback_us: int | None = None
    ) -> None:
        fb = fallback_us if fallback_us is not None else now_us()
        ts_us = extract_record_ts_us(raw_value, fb)
        hour_anchor_us = ts_us - (ts_us % 3_600_000_000)
        self._buffers[(topic, hour_anchor_us, partition)].append(raw_value)
        self._buffered_count += 1

    def flush_all(self) -> int:
        if not self._buffers:
            return 0
        uploaded = 0
        flush_us = now_us()
        for (topic, hour_anchor_us, partition), records in list(self._buffers.items()):
            if not records:
                continue
            body = format_jsonl_payload(records)
            if not body:
                continue
            key = build_bronze_s3_key(
                topic,
                hour_anchor_us,
                partition,
                flush_us,
                bronze_prefix=self.bronze_prefix,
            )
            self.s3.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=body,
                ContentType="application/x-ndjson",
            )
            uploaded += 1
            self.log.info("archived %d records -> s3://%s/%s", len(records), self.bucket, key)
        self._buffers.clear()
        self._buffered_count = 0
        return uploaded

    def run(self) -> None:
        for sig_name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                signal.signal(sig, lambda _s, _f: self.stop())

        consumer = make_consumer(
            self.group_id,
            self.sink_topics,
            from_beginning=self.from_beginning,
            cfg=self.cfg,
            **{"enable.auto.commit": False},
        )
        last_flush = time.monotonic()
        batches_done = 0
        try:
            while self._running:
                msg = consumer.poll(1.0)
                if msg is not None:
                    if msg.error():
                        if is_real_error(msg.error()):
                            self.log.error("kafka poll error: %s", msg.error())
                    else:
                        _, kafka_ts_ms = msg.timestamp()
                        fb_us = epoch_to_us(kafka_ts_ms) if kafka_ts_ms and kafka_ts_ms > 0 else now_us()
                        self.ingest_record(msg.topic(), msg.partition(), msg.value(), fallback_us=fb_us)

                elapsed = time.monotonic() - last_flush
                if self._buffered_count >= self.batch_size or (
                    self._buffered_count > 0 and elapsed >= self.flush_interval_s
                ):
                    files = self.flush_all()
                    consumer.commit(asynchronous=False)
                    last_flush = time.monotonic()
                    if files > 0:
                        batches_done += 1
                        if self.max_batches is not None and batches_done >= self.max_batches:
                            break
        finally:
            if self._buffered_count > 0:
                try:
                    self.flush_all()
                    consumer.commit(asynchronous=False)
                except Exception as exc:  # noqa: BLE001
                    self.log.error("final bronze flush failed: %s", exc)
            consumer.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Archive Kafka trades into MinIO Bronze JSONL.")
    parser.add_argument("--topics", default=",".join(DEFAULT_SINK_TOPICS))
    parser.add_argument("--group-id", default="bronze-sink")
    parser.add_argument("--batch-size", type=int, default=5_000)
    parser.add_argument("--flush-interval-seconds", type=float, default=30.0)
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--max-batches", type=int, default=None)
    args = parser.parse_args()

    topic_list = [t.strip() for t in args.topics.split(",") if t.strip()]
    BronzeSinkRunner(
        topic_list,
        group_id=args.group_id,
        batch_size=args.batch_size,
        flush_interval_s=args.flush_interval_seconds,
        from_beginning=args.from_beginning,
        max_batches=args.max_batches,
    ).run()


if __name__ == "__main__":
    main()
