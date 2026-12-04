# ADR-0006: Spark Structured Streaming writes the live trades into the lakehouse

- Status: Proposed
- Date: 2026-12-04
- Deciders: R4 (proposer); R2, R3 and R5 to review

## Context
Live trades reach `silver.trades` only through the Kafka archiver (ING-08, not built yet) and a daily batch job. Late
trades, malformed messages and stream gaps are therefore visible a day later at best. Flink (ADR-0003) serves alerts
within seconds and drops events beyond its allowed lateness; it is not meant to keep the corrected history.

## Decision
- A Spark Structured Streaming job (`cg_batch.jobs.stream_trades`) consumes `canonical.trades.v1` and MERGEs into
  `silver.trades` and `gold.symbol_features_1m` about once a minute. Flink stays the engine for detection.
- Result is exactly-once because the writes are idempotent (MERGE on `event_id` / window), not because of transactions.
- Batch loads of `silver.trades` go through an Iceberg branch (write, audit, publish).
- New tables, owned by R4: `silver.trades_quarantine`, `gold.stream_quality_1m`. No contract or topic changes.

## Consequences
- + Same image, operator, parser and feature functions as the batch jobs; no new service.
- + Late trades correct their window; bad messages are kept with their Kafka position.
- − One more always-on driver and executor (2 GB). `--available-now` is the alternative on small machines.
- − A commit per minute creates small files: `lakehouse_maintenance` becomes necessary.
- − Batch and stream write the same tables; a conflicting commit fails and is retried.
- Follow-up: add `batch/stream_trades (R4)` to the consumers of `canonical.trades.v1` in `contracts/kafka-topics.yaml`.

## Alternatives considered
- **Flink Iceberg sink**: needs new jars in R2/R3's image, and PyFlink has no MERGE; upserts need equality deletes.
- **Kafka Connect Iceberg sink**: another service, append-only, no validation or USD conversion.
- **Only the archiver + batch**: what exists; a day of latency.
