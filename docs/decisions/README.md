# Architecture Decision Records

One file per decision: `ADR-XXXX-short-title.md`. Status: Proposed → Accepted → (Superseded by ADR-YYYY).
Write one whenever you: change a contract incompatibly, pick/replace a technology, or change a cross-team convention.

| ADR | Title | Status |
|---|---|---|
| [0001](ADR-0001-local-first-kubernetes.md) | Local-first Kubernetes (kind), then GCP VMs | Cloud part superseded by 0007 |
| [0002](ADR-0002-object-storage.md) | S3-compatible object storage: MinIO locally, GCS in cloud | GCS part superseded by 0007 |
| [0003](ADR-0003-pyflink-pure-logic.md) | PyFlink for streaming; business logic in pure Python | Accepted |
| [0004](ADR-0004-microsecond-timestamps.md) | Integer epoch-microsecond timestamps in all messages | Accepted |
| [0005](ADR-0005-iceberg-jdbc-catalog.md) | Iceberg tables with a JDBC (Postgres) catalog | Accepted |
| [0006](ADR-0006-minio-fork-pinned-platform.md) | MinIO community fork, pinned platform versions, CRD-validated manifests | Accepted |
| [0007](ADR-0007-local-only-wsl2.md) | Run everything on the team's machines (WSL2 + kind), no cloud | Accepted |
| [0008](ADR-0008-streaming-lakehouse.md) | Spark Structured Streaming writes live trades into the lakehouse | Proposed |
| [0009](ADR-0009-bronze-archiver.md) | Custom Python Bronze Archiver (`BronzeArchiver`) for Kafka → MinIO | Accepted |
| [0010](ADR-0010-btc-replay.md) | BTC conversion in historical replay (previous closed BTCUSDT minute) | Proposed |
| 0011 | Reserved for an open PR (R2 multi-paradigm expansion) | - |
| [0012](ADR-0012-single-vps-hosting.md) | One rented Linux VPS running Kubernetes with kubeadm (no Docker); personal, least-privilege access | Proposed |
| [0013](ADR-0013-grafana-single-pane.md) | Grafana is the one place to watch: metrics, Loki logs, Airflow/MLflow databases, alerts | Proposed |

Template:

```markdown
# ADR-XXXX: Title
- Status: Proposed | Accepted | Superseded by ADR-YYYY
- Date: YYYY-MM-DD
- Deciders: R?
## Context
## Decision
## Consequences (good, bad, follow-ups)
## Alternatives considered
```
