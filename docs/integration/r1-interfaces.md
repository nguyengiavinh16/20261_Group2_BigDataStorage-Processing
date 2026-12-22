# R1 platform interfaces: what the platform provides and what each role must match

Owner: R1. This is the contract between the platform and the components of R2–R5, just like `contracts/` is
between components. Changing a row here = PR reviewed by the affected role.
Platform target: **each member's machine, WSL2 Ubuntu + kind, no cloud** (ADR-0007).
Status legend: ✅ provided and matched today · 🔶 provided, the role still has to adopt it · ⏳ will be matched later.

## 1. Service endpoints (identical on every machine, both layouts)

| Service | In-cluster DNS | From WSL / Windows browser |
|---|---|---|
| Kafka | `cg-kafka-kafka-bootstrap.cg-kafka:9092` | `localhost:32100` (brokers advertise `localhost:32000`, `ha`: `32000-32002`) |
| Object storage (S3 API, MinIO) | `http://cg-minio.cg-storage:9000` | `http://localhost:30900` (console `:30901`) |
| Lake bucket | `cg-lake` (also in every storage Secret as `CG_STORAGE__BUCKET`) | |
| Postgres | `cg-postgres.cg-storage:5432` (DBs `iceberg_catalog`, `mlflow`, `airflow`) | `localhost:30432` |
| MongoDB | `cg-mongo.cg-serving:27017` | `localhost:30017` |
| Redis | `cg-redis.cg-serving:6379` | `localhost:30379` |
| MLflow | `http://cg-mlflow.cg-batch:5000` | `http://localhost:30500` |
| Grafana | `kps-grafana.cg-monitoring` | `http://localhost:30300` (VPS: same address through the SSH tunnel); start at *CryptoGuard · Operations* |
| Loki (logs, ADR-0013) | `cg-loki.cg-monitoring:3100` | Grafana → Explore → Loki: `{namespace="cg-stream", app="cg-detector"}` |
| Airflow UI | `airflow-webserver.cg-batch:8080` | `http://localhost:30808` |
| Trino (optional) | `trino.cg-serving:8080`, catalog `cg` | `localhost:30880` |

WSL2 forwards `localhost` ports to Windows, so the Windows browser opens Grafana/MLflow/Airflow directly.

## 2. Secrets (created by `make secrets` from `.env`, never committed)

| Secret | Keys | Used by | Status |
|---|---|---|---|
| `cg-stream/cg-detector-checkpoints` | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (MinIO user `cg-stream`: rw `cg-lake/flink/*`) | R3 detector FlinkDeployments (DET-07) | ✅ name/keys match R3's manifests |
| `cg-stream/cg-stream-env` | `CG_STORAGE__ACCESS_KEY/SECRET_KEY/ENDPOINT/BUCKET`, `AWS_*` (same user) | R2 normalizer, any other Flink job | 🔶 R2 adds `envFrom` when the normalizer needs S3 |
| `cg-batch/cg-batch-env` | `CG_STORAGE__ACCESS_KEY/SECRET_KEY/BUCKET`, `CG_POSTGRES__USER/PASSWORD` (MinIO user `cg-batch`: rw `bronze/*`, `warehouse/*`, `tmp/*`) | R4 SparkApplications + Airflow (BAT-02/03) | ✅ name/keys match R4's manifests |
| `cg-ingest/cg-ingest-env` | `CG_STORAGE__*`, `AWS_*` (MinIO user `cg-ingest`: read `bronze/*`, write `bronze/kafka/*`) | R2 archiver (ING-08), replay (ING-07) | 🔶 R2 adds `envFrom: [{secretRef: {name: cg-ingest-env}}]` |
| `cg-batch/cg-mlflow-env` | `AWS_*`, `MLFLOW_S3_ENDPOINT_URL`, `MLFLOW_BACKEND_STORE_URI` | MLflow server only (clients need no S3 keys: artifacts are proxied) | ✅ |
| `cg-batch/airflow-metadata`, `cg-batch/airflow-webserver-secret` | `connection`, `webserver-secret-key` | Airflow chart | ✅ |
| `cg-serving/cg-trino-env` | `AWS_*` (read-only `warehouse/*`), `CG_POSTGRES__*` | Trino | ✅ |
| `cg-storage/cg-minio`, `cg-minio-users`, `cg-postgres` | root/admin credentials | platform only | ✅ |

**Least privilege:** each role has its own MinIO user (policies in `infra/k8s/storage/minio.local.yaml`).
`make smoke` proves `cg-stream` can write `flink/` and is denied on `bronze/`. Need another prefix? Open a PR on the
policy, do not use the root key in a pod.

## 3. Observability convention (no per-team setup needed)

Any pod with label `app.kubernetes.io/part-of: cryptoguard` **and** a container port named **`metrics`** in
`cg-ingest`, `cg-stream`, `cg-batch` or `cg-serving` is scraped every 15 s (`infra/k8s/monitoring/cg-components.podmonitor.yaml`).

| Component | Port | Status |
|---|---|---|
| Collectors (R2) | 9108 `metrics` | ✅ already in `ingest/k8s/collector.yaml` |
| Detector Flink jobs (R3) | 9249 `metrics` (Flink Prometheus reporter) | ✅ already in DET-07 manifests |
| Normalizer Flink job (R2) | 9249 `metrics` in the podTemplate | ✅ |
| API (R5) | 8000 `metrics` (same port serves the API and `/metrics`) | ✅ |
| Sinks (R5) | 8001 `metrics` | ✅ |
| R4 flow exporter | `metrics` (`batch/k8s/monitoring/flow-exporter.yaml`) | ✅ |
| Airflow, Spark | not scraped (batch); job logs + Spark UI instead | n/a |

Do **not** add a Service/ServiceMonitor for a pod that already matches this rule: every series would be
scraped twice. Dashboards owned by a role (R4 `batch/k8s/monitoring/*.json`, R5 `serving/grafana/*.json`)
are loaded by `make dashboards` together with R1's; Grafana "export for sharing" files are accepted.

Deploying the apps: `make app-images`, then `make deploy-apps APPS=realtime|batch|all`
(`infra/scripts/deploy-apps.sh`, order: sink → Flink → collectors; DDL → Spark streaming). Before any
cluster, `make e2e-offline` checks every hand-off between roles with the real captured samples.

Metric names must start with `cg_<component>_` (CONTRIBUTING §6). Dashboards (`infra/grafana/build_dashboards.py`)
already query: `cg_collector_*`, `cg_normalizer_dlq_total`, `cg_normalizer_duplicates_total`, `cg_detector_*`
(incl. histogram `cg_detector_latency_ms`), `cg_api_requests*`, `cg_sink_messages*`.

## 4. Images (built in WSL, loaded into kind, tag `dev`)

| Component | Build | Dockerfile owner |
|---|---|---|
| `cg-ingest` | `make image-ingest` | R2 |
| `cg-detector` | `make image-detector` | R3 (`streaming/detector/Dockerfile`) |
| `cg-streaming` | `make image-streaming` | R2/R3 shared image (keep or drop, decide in a PR) |
| `cg-batch`, `cg-airflow` | `make image-batch`, `make image-airflow` | R4 |
| `cg-serving` | `make image-serving` | R5 |
| `cg-mlflow` | `make image-mlflow` | R1 |

No registry: images never leave the machine. Use `imagePullPolicy: IfNotPresent` or `Never` (kind has no access to
local Docker images otherwise). After rebuilding, `make image-<x>` re-loads it; restart the pod to pick it up.

## 5. Platform versions everyone builds against (`infra/versions.env`)

Kubernetes 1.36 (kind node image pinned by digest) · Strimzi 1.3.1 (Kafka 4.3.2, API **`kafka.strimzi.io/v1` only**) ·
Flink Kubernetes Operator 1.16.1 (supports Flink `v1_20`, R3 uses 1.20.5) · Spark Operator 2.6.0 · Airflow chart 1.16.0
(Airflow 2.10.5) · kube-prometheus-stack 94.2.2 · MLflow 3.18.0 · MinIO fork `pgsty/minio` (ADR-0006).

`make validate` checks every manifest (including R2–R5 `k8s/` folders, as warnings) against the CRD schemas of these
exact versions. Verified on 2026-11-30: R3's `detector*.flinkdeployment.yaml`, R4's `apply-ddl.sparkapplication.yaml`
and Airflow RBAC are valid as-is.

## 6. Cluster layouts (ADR-0007)

| Layout | Nodes | Kafka | Who | Command |
|---|---|---|---|---|
| `single` (default) | 1 kind node | 1 broker, RF 1 | every member, daily work | `make up` |
| `ha` | 1 control plane + 3 workers | 3 brokers on 3 workers, RF 3, min ISR 2 | demo machine (≥ 24 GB in WSL2) | `make up LAYOUT=ha` |

Your manifests must work on **both**: do not pin pods to node names, do not assume one node, keep `resources` set.
In `ha` the control plane is tainted, so pods run on the 3 workers.

## 7. Data safety

Everything lives in one WSL2 virtual disk. `make down`, `wsl --unregister` or a broken distro deletes PVC data.
`make backup` writes Postgres (Iceberg catalog, MLflow, Airflow) and the MinIO lake to `backups/<timestamp>/`;
copy it to Windows or an external disk before risky operations. `make restore BACKUP=...` loads it into a fresh cluster.

## 8. Match-later checklist (tracked in team/01 task board)

| # | With | What | When |
|---|---|---|---|
| M1 | R2 | `envFrom` `cg-ingest-env` in archiver/replay pods; `metrics` port on the normalizer FlinkDeployment | ING-06/07/08 |
| M2 | R3, R4 | Verify jobs on `LAYOUT=ha` (multi-node scheduling, Kafka RF 3) before the demo | demo rehearsal |
| M3 | R4 | Raise `data_budget` only on the demo machine (config override via `.env`), never in `config/local.yaml` defaults | BAT-11 |
| M4 | R5 | `metrics` port on API/sink pods; MLflow URI `http://cg-mlflow.cg-batch:5000` in-cluster | MLS-03/04/08 |
| M5 | all | GitHub usernames in `.github/CODEOWNERS`, then `make protect-main` (repo admin) | INF-01 |
| M6 | all | Remove the unused `config/cloud.yaml` and cloud tasks in team/02–05 (team PR, owners' files) | next sync |
