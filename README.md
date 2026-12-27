# CryptoGuard

CryptoGuard is a Big Data platform that detects **crypto market manipulation** (pump-and-dump, abnormal
volume bursts) across several exchanges in real time, and scores **on-chain laundering risk** of Ethereum
wallets by tracing funds from sanctioned or reported addresses.

It combines a streaming path (Kafka + Flink) that raises alerts within seconds with a batch lakehouse
(Airflow + Spark + Iceberg) that builds history, labels, baselines, a wallet graph and training data for
machine-learning models (Spark MLlib, scikit-learn, MLflow). Everything runs on Kubernetes, either on a
laptop (kind inside WSL2) or on a single Linux server (kubeadm); no managed cloud service is used.

Course project for *Big Data Storage and Processing* (2026.1), Group 2.

---

## Contents

1. [Features](#features)
2. [Architecture](#architecture)
3. [Technology stack](#technology-stack)
4. [Repository layout](#repository-layout)
5. [Getting started](#getting-started)
6. [Running the pipelines](#running-the-pipelines)
7. [Web interfaces](#web-interfaces)
8. [Monitoring](#monitoring)
9. [Testing and CI](#testing-and-ci)
10. [Configuration](#configuration)
11. [Documentation](#documentation)
12. [Limitations](#limitations)

---

## Features

| Area | What it does |
|---|---|
| Ingestion | WebSocket collectors for Binance and OKX trades (Coinbase and Kraken available), Ethereum ERC-20 transfers over JSON-RPC, historical replay from binance.vision |
| Normalisation | Exchange adapters to one canonical trade schema, de-duplication by `event_id`, event-time watermarks, dead-letter queues for invalid or late records |
| Real-time detection | 1-minute and 5-minute windows per symbol and exchange, volume z-scores against a rolling baseline, rule-based pump/dump detection, optional ML scoring, alerts merged into cases |
| Lakehouse | Immutable Bronze archive in object storage, Silver and Gold Apache Iceberg tables, streaming ingestion with Spark Structured Streaming, data-quality gates and table maintenance |
| On-chain analytics | Wallet transfer graph, label sources (OFAC sanctions list, community darklist, pump dataset), taint-style risk propagation, risk scores exported to Redis and MongoDB |
| Machine learning | Offline evaluation on real historical pump events, Spark MLlib retraining (GBT + KMeans) with an MLflow registry and a champion/challenger gate |
| Serving | FastAPI service for alerts, cases, market summary, wallet risk, model scores and data quality, and a market terminal for alerts, cases and the pump model |
| Operations | One Grafana for metrics (Prometheus), logs (Loki) and pipeline status, smoke tests per profile, backup/restore, fault-injection targets |

## Architecture

```
 Exchange WebSockets ─┐                       ┌──────────── cg-stream (Apache Flink) ────────────┐
 (Binance, OKX)       ├─▶ collectors ─▶ Kafka │ normalizer ─▶ canonical.trades.v1, dlq.*          │
 Ethereum JSON-RPC ───┘    (cg-ingest)  raw.* │ detector   ─▶ features.symbol_1m.v1, alerts.v1    │
                                              └───────────────▲──────────────────┬────────────────┘
                                                              │ baselines,       │
                                                              │ wallet risk      ▼
                     archiver: every topic ─▶ Bronze        Redis            sink ─▶ MongoDB ─▶ API + dashboard
                                                │                                     (cg-serving)
 binance.vision, AWS public                     ▼
 blockchain data, OFAC, darklist ─▶ Airflow ─▶ Spark ─▶ Silver / Gold (Iceberg on MinIO)
                                    (cg-batch)     └─▶ wallet graph ─▶ risk ─▶ Redis / MongoDB
                                                   └─▶ MLlib training ─▶ MLflow registry ─▶ detector
```

| Path | Latency | Purpose |
|---|---|---|
| Hot | seconds | Detect suspicious activity while it happens |
| Cold | hours to days | History, labels, baselines, wallet graph, training data |
| Feedback | daily | Batch results (baselines, wallet risk, models) enrich the hot path |
| Replay | on demand | Re-run real historical pumps through the detector for evaluation and demos |

Design principles:

- **Contracts first.** Components only share the JSON Schemas and topic registry in [`contracts/`](contracts/)
  and the table definitions in [`batch/ddl/`](batch/ddl/).
- **Pure logic, thin engines.** Parsing, features, rules and metrics are plain Python functions with unit
  tests; Flink, Spark and Airflow code only wires inputs and outputs.
- **Same features online and offline.** `cryptoguard_common.features` is used by both Flink and Spark.
- **Live and replay never mix.** Replay uses its own topics, collections and Flink deployment.

Details: [docs/architecture.md](docs/architecture.md) and the decision records in
[docs/decisions/](docs/decisions/).

## Technology stack

Versions are pinned in [`infra/versions.env`](infra/versions.env).

| Layer | Technology |
|---|---|
| Orchestration | Kubernetes 1.36 (kind on laptops, kubeadm + containerd on a server), Helm |
| Messaging | Apache Kafka (KRaft) via the Strimzi operator |
| Stream processing | Apache Flink 1.20 (PyFlink) via the Flink Kubernetes Operator |
| Batch processing | Apache Spark 3.5 via the Spark Operator, Apache Airflow 2.10 |
| Storage | MinIO (S3-compatible), Apache Iceberg (JDBC catalog on PostgreSQL), MongoDB, Redis |
| Machine learning | Spark MLlib, scikit-learn, XGBoost, MLflow 3.18 |
| Serving | FastAPI, vanilla JavaScript terminal |
| Observability | Prometheus, Grafana, Loki, Grafana Alloy (kube-prometheus-stack) |
| Language | Python 3.11 |

## Repository layout

```
contracts/      JSON Schemas, Kafka topic registry, samples and reference tables (shared by every component)
libs/common/    cryptoguard_common: config, time helpers, contract validation, shared feature definitions
config/         base.yaml + local.yaml: symbols, thresholds, endpoints (overridable with CG_* variables)
ingest/         exchange and Ethereum collectors, historical replay, Bronze archiver
streaming/      Flink jobs: normalizer/ and detector/
batch/          Airflow DAGs, Spark jobs, Iceberg DDL, wallet graph, data-quality checks
ml/             training, evaluation, Spark MLlib retraining
serving/        Kafka -> MongoDB sink, FastAPI service, web dashboard, model dashboard for Grafana
infra/          Kubernetes manifests, Helm values, Grafana dashboards, cluster and VPS scripts
docs/           architecture, data contracts, setup guides, decision records, final report and slides
```

## Getting started

### Prerequisites

| | Laptop (kind) | Server (kubeadm) |
|---|---|---|
| OS | Windows 11 with WSL2 Ubuntu 24.04, or Linux | Ubuntu 24.04 |
| Memory | 16 GB (one profile at a time), 32 GB for everything | 24 GB minimum, 48 GB recommended |
| Tools | Docker, kind, kubectl, Helm 3, Python 3.11, make, git | installed by `infra/vps/bootstrap-node.sh` |

### 1. Check the code without a cluster

```bash
git clone https://github.com/nguyengiavinh16/20261_Group2_BigDataStorage-Processing.git cryptoguard
cd cryptoguard
make dev-install     # virtual environment + shared library + dev tools
make lint test       # ruff + unit tests + contract validation
make e2e-offline     # recorded exchange frames -> collectors -> normalizer -> Bronze -> detector -> sink -> API
```

### 2. Run the platform on a laptop (kind inside WSL2)

Full guide: [docs/local-setup.md](docs/local-setup.md).

```bash
make doctor          # checks WSL2 memory, Docker, tools and free ports
make up              # kind cluster, secrets (.env is created from .env.example), Kafka + topics, PostgreSQL, MinIO
make smoke           # every check must PASS
make up-all          # + Flink operator, Spark operator, Airflow, MongoDB, Redis, monitoring
make image-mlflow up-mlflow
make smoke PROFILE=all
```

### 3. Run the platform on one Linux server (kubeadm)

Full guide: [docs/vps-setup.md](docs/vps-setup.md). In short, as root on a fresh Ubuntu 24.04 server:

```bash
infra/vps/bootstrap-node.sh all      # containerd, kubeadm, BuildKit, CNI, storage, SSH hardening, firewall
```

then, as the admin user, the same `make` targets as on a laptop with `CLUSTER_DRIVER=kubeadm`.
`infra/vps/users.sh` creates personal accounts (Linux, Kubernetes RBAC, Grafana, Airflow, MinIO), and the
web interfaces are reached through SSH tunnels.

## Running the pipelines

```bash
make app-images                  # build every application image into the cluster
make deploy-apps APPS=realtime   # API + sinks, Flink normalizer + detector, collectors, archiver
make deploy-apps APPS=batch      # Iceberg DDL, Spark streaming lakehouse, flow exporter
make apps-status                 # pods, FlinkDeployments, SparkApplications
```

Batch jobs are scheduled by Airflow. Unpause and trigger the DAGs in this order:
`binance_vision_daily`, `labels_refresh`, `aws_eth_transfers_daily`, `data_quality_daily`, `ml_retrain_daily`.

A quiet market produces features but few alerts. To see detections on real historical pumps, run the
replay job (`ingest/k8s/replay.job.yaml`) with the replay detector (`streaming/k8s/detector-replay.flinkdeployment.yaml`),
see [ADR-0010](docs/decisions/ADR-0010-btc-replay.md).

## Web interfaces

| Interface | URL | Purpose |
|---|---|---|
| Terminal | `http://localhost:30800/terminal/` | Live market, alerts, cases, pump insights, model results |
| API | `http://localhost:30800/docs` | Alerts, cases, market summary, wallet risk, data quality, model |
| Grafana | `http://localhost:30300` | Metrics, logs and pipeline status (start with *CryptoGuard · Operations*) |
| Airflow | `http://localhost:30808` | Batch DAGs |
| MLflow | `http://localhost:30500` | Experiments and model registry |
| MinIO console | `http://localhost:30901` | Bronze, Silver and Gold files |

On a laptop these ports are forwarded from WSL2 to Windows. On a server they listen on the loopback
interface only and are opened through an SSH tunnel ([docs/vps-setup.md](docs/vps-setup.md), section 6).
API routes: [serving/API.md](serving/API.md).

## Monitoring

Grafana is the single place to watch the system ([ADR-0013](docs/decisions/ADR-0013-grafana-single-pane.md)):

- **CryptoGuard · Operations (start here)**: health of every component, Kafka lag, Flink jobs, DAG runs, recent errors.
- **CryptoGuard · Platform / Kafka / Data pipeline**: cluster resources, topic throughput and lag, end-to-end latency.
- **CryptoGuard · Data flows**: batch and streaming lakehouse flows (rows written, freshness, quality gates).
- **CryptoGuard · Models** and **O5 Market / O7 Data quality**: model scores, retraining runs, market and data-quality views.
- **Explore → Loki**: logs of every pod, for example `{namespace="cg-stream"}`.

Grafana alert rules cover restarting or not-ready pods, components that stop exposing metrics, Kafka
consumer lag, low node memory and failed Airflow DAG runs.

## Testing and CI

| Command | Scope |
|---|---|
| `make lint test` | ruff, unit tests of every component, contract samples |
| `make e2e-offline` | the whole hand-off chain without a cluster |
| `make validate` | static checks of every Kubernetes manifest (labels, images, resources, CRD schemas) |
| `make smoke PROFILE=<profile>` | acceptance checks against a running cluster |
| `make test-mllib` | Spark MLlib job tests inside the Spark image |

GitHub Actions ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs lint, tests, the offline
end-to-end test, generated-file checks, manifest validation, ShellCheck and the Spark MLlib tests on every
pull request.

## Configuration

| File | Content |
|---|---|
| [`config/base.yaml`](config/base.yaml), [`config/local.yaml`](config/local.yaml) | Symbols, exchanges, detection thresholds, endpoints; any key can be overridden with `CG_<SECTION>__<KEY>` |
| [`.env.example`](.env.example) | Template for local secrets; copied to `.env` (git-ignored) and loaded into Kubernetes Secrets by `make secrets` |
| [`infra/versions.env`](infra/versions.env) | Pinned versions of every image, chart and tool |
| [`contracts/kafka-topics.yaml`](contracts/kafka-topics.yaml) | Kafka topics; the Strimzi `KafkaTopic` resources are generated from it (`make gen-topics`) |

No secret is stored in the repository.

## Documentation

| Document | Content |
|---|---|
| [Final report (PDF)](docs/report/CryptoGuard-report.pdf) | The project report; LaTeX source in [docs/report/latex/](docs/report/latex/) |
| [Slides (PDF)](docs/report/CryptoGuard-slides.pdf) | The final presentation |
| [docs/architecture.md](docs/architecture.md) | Paths, component map, design principles |
| [docs/data-contracts.md](docs/data-contracts.md) | Messages, topics, keys, timestamps, reason codes |
| [docs/source-notes.md](docs/source-notes.md) | Data sources and their pitfalls |
| [docs/exchanges.md](docs/exchanges.md) | Exchange APIs used by the collectors |
| [docs/local-setup.md](docs/local-setup.md) | Laptop setup (WSL2 + kind) |
| [docs/vps-setup.md](docs/vps-setup.md) | Single-server setup (kubeadm), team access |
| [docs/runbooks/r1-operations.md](docs/runbooks/r1-operations.md) | Day-to-day operations |
| [docs/decisions/](docs/decisions/) | Architecture decision records |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Branches, commits, pull requests |
| Component READMEs | [ingest](ingest/README.md), [streaming](streaming/README.md), [detector](streaming/detector/README.md), [batch](batch/README.md), [ml](ml/README.md), [serving](serving/README.md), [infra](infra/README.md) |

## Limitations

- Pump labels come from historical events (2018–2021) on small-cap pairs, while the live stream watches
  BTC-USDT and ETH-USDT; live alerts therefore have no ground truth, and models are evaluated offline.
- The rule thresholds are starting points tuned on replayed events, not production-calibrated values.
- The platform is sized for a laptop or one server; it is not a highly available production deployment.
- CryptoGuard flags statistical anomalies and risk scores. It does not give trading advice or legal
  conclusions about any wallet or person.
