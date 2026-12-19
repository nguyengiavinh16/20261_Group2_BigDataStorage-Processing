"""Kafka -> Bronze archiver (ING-08, owner R2).

Consumes raw.*, canonical.*, features.*, alerts.*, dlq.* and writes gzipped JSONL to:
  s3://<bucket>/<bronze_prefix>/kafka/<topic>/dt=YYYY-MM-DD/hour=HH/<partition>-<first_offset>.jsonl.gz
(or to --local-dir for offline tests / local dev without MinIO).
Commits Kafka offsets only after the object is durably written (at-least-once; Silver deduplicates on event_id).
"""

from __future__ import annotations

import argparse
import gzip
import json
import signal
import time
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from prometheus_client import Counter, start_http_server

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic_registry
from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import epoch_to_us, iso_to_us, now_us

ARCHIVER_OBJECTS = Counter(
    "cg_archiver_objects_written_total",
    "Bronze archive objects written per topic",
    ["topic"],
)
ARCHIVER_RECORDS = Counter(
    "cg_archiver_records_written_total",
    "Bronze archive records written per topic",
    ["topic"],
)
ARCHIVER_ERRORS = Counter(
    "cg_archiver_flush_errors_total",
    "Bronze archive flush errors per topic",
    ["topic"],
)

_TS_US_KEYS = (
    "event_ts_us",
    "snapshot_ts_us",
    "block_ts_us",
    "window_start_ts_us",
    "detected_at_ts_us",
    "ingest_ts_us",
)


def default_archive_topics() -> list[str]:
    """Return all live (non-replay) topics from contracts/kafka-topics.yaml."""
    return [
        entry["name"]
        for entry in topic_registry()["topics"]
        if not entry["name"].startswith("replay.")
    ]


def extract_record_ts_us(raw_bytes: bytes, fallback_us: int) -> int:
    """Extract event/ingest timestamp (microseconds UTC) for dt/hour partitioning."""
    try:
        obj = json.loads(raw_bytes)
        if isinstance(obj, dict):
            for key in _TS_US_KEYS:
                val = obj.get(key)
                if val is not None:
                    return epoch_to_us(val)
            for legacy_key in ("event_ts", "ingest_ts"):
                val = obj.get(legacy_key)
                if val:
                    text = str(val).strip()
                    if text.endswith(("Z", "z")) and "." in text:
                        try:
                            return iso_to_us(text)
                        except ValueError:
                            return iso_to_us(text[:-1])
                    return iso_to_us(text)
    except Exception:  # noqa: BLE001
        pass
    return fallback_us


def build_bronze_s3_key(
    bronze_prefix: str,
    topic_name: str,
    record_ts_us: int,
    partition: int,
    first_offset: int,
) -> str:
    """Build object key: <bronze_prefix>/kafka/<topic>/dt=YYYY-MM-DD/hour=HH/<partition>-<first_offset>.jsonl.gz."""
    dt = datetime.fromtimestamp(record_ts_us / 1_000_000.0, tz=timezone.utc)
    date_part = dt.strftime("%Y-%m-%d")
    hour_part = dt.strftime("%H")
    prefix = bronze_prefix.strip("/")
    return f"{prefix}/kafka/{topic_name}/dt={date_part}/hour={hour_part}/{partition}-{first_offset}.jsonl.gz"


def format_jsonl_gz(lines: Sequence[bytes | str]) -> bytes:
    """Normalize records to one JSON line each and gzip-compress."""
    cleaned: list[str] = []
    for item in lines:
        text = item.decode("utf-8", errors="replace") if isinstance(item, bytes) else item
        one_line = text.strip()
        if "\n" in one_line or "\r" in one_line:
            try:
                one_line = json.dumps(
                    json.loads(one_line), ensure_ascii=False, separators=(",", ":")
                )
            except json.JSONDecodeError:
                one_line = " ".join(one_line.splitlines())
        if one_line:
            cleaned.append(one_line)
    if not cleaned:
        return b""
    payload = ("\n".join(cleaned) + "\n").encode("utf-8")
    return gzip.compress(payload)


def make_s3_client(cfg: dict) -> Any:
    """Create S3 client lazily so local_dir mode never imports boto3/botocore."""
    import boto3
    from botocore.config import Config

    st = cfg["storage"]
    kwargs: dict[str, Any] = {
        "endpoint_url": st["endpoint"],
        "region_name": st.get("region", "us-east-1"),
    }
    if st.get("access_key"):
        kwargs["aws_access_key_id"] = st["access_key"]
    if st.get("secret_key"):
        kwargs["aws_secret_access_key"] = st["secret_key"]
    if st.get("path_style", True):
        kwargs["config"] = Config(s3={"addressing_style": "path"})
    return boto3.client("s3", **kwargs)


class BronzeArchiver:
    """Buffers Kafka messages by (topic, hour_utc, partition) and writes .jsonl.gz objects to Bronze."""

    def __init__(
        self,
        cfg: dict | None = None,
        topics_list: Sequence[str] | None = None,
        *,
        group_id: str = "cg-archiver",
        batch_size: int = 5_000,
        flush_interval_s: float = 30.0,
        from_beginning: bool = True,
        max_batches: int | None = None,
        s3_client: Any | None = None,
        local_dir: str | Path | None = None,
    ) -> None:
        self.cfg = cfg or load_config()
        self.log = get_logger("archiver.bronze")
        self.topics_list = (
            list(topics_list) if topics_list is not None else default_archive_topics()
        )
        self.group_id = group_id
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self.from_beginning = from_beginning
        self.max_batches = max_batches
        self.local_dir = Path(local_dir) if local_dir is not None else None
        self.s3 = None if self.local_dir is not None else (s3_client or make_s3_client(self.cfg))
        self.bucket = self.cfg["storage"]["bucket"]
        self.bronze_prefix = self.cfg["storage"].get("bronze_prefix", "bronze")
        self._running = True

        # (topic, hour_anchor_us, partition) -> (first_offset, [raw_bytes])
        self._buffers: dict[tuple[str, int, int], tuple[int, list[bytes]]] = {}
        self._buffered_count = 0

    def consumer_config(self) -> dict[str, Any]:
        """Kafka consumer settings; defaults to earliest so initial startup never drops records."""
        return {
            "bootstrap.servers": self.cfg["kafka"]["bootstrap_servers"],
            "group.id": self.group_id,
            "auto.offset.reset": "earliest" if self.from_beginning else "latest",
            "enable.auto.commit": False,
        }

    def stop(self) -> None:
        self._running = False

    def ingest_record(
        self,
        topic_name: str,
        partition: int,
        raw_value: bytes,
        *,
        offset: int = 0,
        fallback_us: int | None = None,
    ) -> None:
        """Buffer one Kafka record into its UTC hour bucket."""
        fb = fallback_us if fallback_us is not None else now_us()
        ts_us = extract_record_ts_us(raw_value, fb)
        hour_anchor_us = ts_us - (ts_us % 3_600_000_000)
        bucket_key = (topic_name, hour_anchor_us, partition)
        if bucket_key not in self._buffers:
            self._buffers[bucket_key] = (offset, [raw_value])
        else:
            first_offset, items = self._buffers[bucket_key]
            self._buffers[bucket_key] = (min(first_offset, offset), items)
            items.append(raw_value)
        self._buffered_count += 1

    def _write_object(self, key: str, body: bytes) -> str:
        if self.local_dir is not None:
            dest = self.local_dir / key
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(body)
            return str(dest)
        assert self.s3 is not None
        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=body,
            ContentType="application/gzip",
        )
        return f"s3://{self.bucket}/{key}"

    def flush_all(self) -> list[str]:
        """Flush all buffered buckets to S3/MinIO or local_dir. Returns written object URIs."""
        if not self._buffers:
            return []

        written: list[str] = []
        for (topic_name, hour_anchor_us, partition), (first_offset, records) in list(
            self._buffers.items()
        ):
            if not records:
                continue
            body = format_jsonl_gz(records)
            if not body:
                continue
            key = build_bronze_s3_key(
                self.bronze_prefix, topic_name, hour_anchor_us, partition, first_offset
            )
            try:
                uri = self._write_object(key, body)
            except Exception:
                ARCHIVER_ERRORS.labels(topic_name).inc()
                raise
            ARCHIVER_OBJECTS.labels(topic_name).inc()
            ARCHIVER_RECORDS.labels(topic_name).inc(len(records))
            written.append(uri)
            self.log.info(f"archived {len(records)} records -> {uri} ({len(body)} bytes)")

        self._buffers.clear()
        self._buffered_count = 0
        return written

    def run(self) -> None:
        """Consume Kafka topics, batch into .jsonl.gz objects, write, and commit offsets."""
        from confluent_kafka import Consumer, KafkaError

        for sig_name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                signal.signal(sig, lambda _s, _f: self.stop())

        consumer = Consumer(self.consumer_config())
        consumer.subscribe(self.topics_list)
        self.log.info(
            f"archiver started topics={len(self.topics_list)} batch_size={self.batch_size} "
            f"flush_interval={self.flush_interval_s}s auto_offset_reset={self.consumer_config()['auto.offset.reset']}"
        )

        last_flush = time.monotonic()
        batches_done = 0
        try:
            while self._running:
                msg = consumer.poll(1.0)
                if msg is not None:
                    err = msg.error()
                    if err:
                        if err.code() != KafkaError._PARTITION_EOF:
                            self.log.error(f"kafka poll error: {err}")
                    elif msg.value() is not None:
                        _, kafka_ms = msg.timestamp()
                        fb_us = (kafka_ms * 1000) if kafka_ms and kafka_ms > 0 else now_us()
                        self.ingest_record(
                            msg.topic(),
                            msg.partition(),
                            msg.value(),
                            offset=msg.offset(),
                            fallback_us=fb_us,
                        )

                elapsed = time.monotonic() - last_flush
                if self._buffered_count >= self.batch_size or (
                    self._buffered_count > 0 and elapsed >= self.flush_interval_s
                ):
                    uris = self.flush_all()
                    consumer.commit(asynchronous=False)
                    last_flush = time.monotonic()
                    if uris:
                        batches_done += 1
                        if self.max_batches is not None and batches_done >= self.max_batches:
                            break
        finally:
            if self._buffered_count > 0:
                try:
                    self.flush_all()
                    consumer.commit(asynchronous=False)
                except Exception as exc:  # noqa: BLE001
                    self.log.error(f"final flush failed: {exc}")
            consumer.close()
            self.log.info("archiver stopped cleanly")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Archive Kafka topics to Bronze (.jsonl.gz)")
    parser.add_argument("--topics", type=str, default=None, help="Comma-separated topics")
    parser.add_argument("--group-id", type=str, default="cg-archiver")
    parser.add_argument("--batch-size", type=int, default=5_000)
    parser.add_argument("--flush-interval-seconds", type=float, default=30.0)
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
    parser.add_argument("--max-batches", type=int, default=None)
    parser.add_argument("--local-dir", type=str, default=None, help="Write locally instead of S3")
    parser.add_argument(
        "--metrics-port",
        type=int,
        default=9108,
        help="Prometheus HTTP metrics port (0 to disable)",
    )
    args = parser.parse_args(argv)

    if args.metrics_port > 0:
        start_http_server(args.metrics_port)

    topics_list = [t.strip() for t in args.topics.split(",") if t.strip()] if args.topics else None
    archiver = BronzeArchiver(
        topics_list=topics_list,
        group_id=args.group_id,
        batch_size=args.batch_size,
        flush_interval_s=args.flush_interval_seconds,
        from_beginning=not args.from_latest,
        max_batches=args.max_batches,
        local_dir=args.local_dir,
    )
    archiver.run()


if __name__ == "__main__":
    main()
