# ADR-0008: Custom Python Bronze Archiver (`BronzeArchiver`) for Kafka → MinIO

- Status: Accepted
- Date: 2026-12-17
- Deciders: R2 (reviewed with R1, R4)

## Context

Task ING-08 requires archiving all live Kafka topics (`raw.*`, `canonical.*`, `features.*`, `alerts.*`, `dlq.*`, excluding `replay.*`) into S3-compatible Bronze object storage (MinIO locally) with layout:

```text
s3://<bucket>/<bronze_prefix>/kafka/<topic>/dt=YYYY-MM-DD/hour=HH/<partition>-<first_offset>.jsonl.gz
```

Two properties are critical on our local-only `kind` cluster (ADR-0007):
1. **Low memory footprint:** the cluster already runs Kafka, Flink, Spark, Airflow, Postgres, MongoDB, Redis, and monitoring on a single laptop.
2. **Event-time partitioning:** R4's `bronze_to_silver_trades` Spark job reads `bronze/kafka/<topic>/dt=YYYY-MM-DD/hour=HH/` partitioned by event time (`event_ts_us` / `block_ts_us` / `window_start_ts_us` / `detected_at_ts_us`, falling back to `ingest_ts_us` or Kafka message timestamp) so trades crossing UTC midnight land in the correct date partition.

## Decision

Implement a lightweight, single-replica Python consumer (`ingest/src/archiver/bronze_archiver.py`, deployed via `ingest/k8s/archiver.yaml` with `256Mi–512Mi` memory limit) using `confluent-kafka` + `boto3`:

- **Topic discovery:** subscribes to all non-`replay.` topics defined in `contracts/kafka-topics.yaml` via `cryptoguard_common.contracts.topic_registry()`.
- **Offset safety:** sets `auto.offset.reset=earliest` and `enable.auto.commit=false`, committing offsets synchronously (`consumer.commit(asynchronous=False)`) strictly *after* `put_object` succeeds (at-least-once; downstream Silver/Gold jobs deduplicate by `event_id` per ADR-0004/C6).
- **Partitioning:** extracts microsecond timestamps (`extract_record_ts_us`) and buckets records by `(topic, hour_utc, partition)` into `.jsonl.gz` objects keyed by `<partition>-<first_offset>.jsonl.gz`. Crash recovery replays uncommitted offsets and overwrites the same `<partition>-<first_offset>.jsonl.gz` object idempotently without creating duplicate files.
- **Local testability:** `--local-dir` mode imports `boto3`/`botocore` lazily so offline unit tests run without S3 dependencies.
- **Observability:** exposes `cg_archiver_objects_written_total{topic}`, `cg_archiver_records_written_total{topic}`, and `cg_archiver_flush_errors_total{topic}` on `:9108`.

## Consequences

- **Good:** Tiny memory footprint (< 150 MiB RSS in local tests), zero JVM/Connect cluster overhead, exact control over event-time `dt=`/`hour=` paths matching R4's Spark readers, and fast unit testability in Python.
- **Bad:** Single-process throughput ceiling (~10k–30k msg/s), which is well above our local watchlist rate; if P4 scale requires horizontal partitioning, multiple `BronzeArchiver` replicas in the same consumer group `cg-archiver` can share Kafka partitions since object keys include `<partition>-<first_offset>`.
- **Follow-ups:** R1 scrapes `:9108` via `cg-components.podmonitor.yaml`; R4 reads `bronze/kafka/<topic>/dt=YYYY-MM-DD/hour=HH/*.jsonl.gz`.

## Alternatives considered

1. **Strimzi Kafka Connect + Confluent/Aiven S3 Sink Connector:** Requires running an additional Kafka Connect JVM cluster (~1–1.5 GiB RAM) plus custom SMTs/partitioners to support mixed topic schemas (`event_ts_us` vs `block_ts_us` vs `window_start_ts_us` vs `RawEnvelope`) and `.jsonl.gz` naming. Rejected due to local memory budget (ADR-0007).
2. **PyFlink `FileSink`:** Would require duplicating Kafka consumers for every layer (`raw`, `canonical`, `features`, `alerts`, `dlq`) in a second Flink job with checkpointed state, adding unnecessary Flink TaskManager slots. Rejected in favor of a dedicated lightweight archiver.
