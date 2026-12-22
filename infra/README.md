# infra/: platform (owner: R1)

Explainer for the team and the defense (technologies, why, Q&A): [docs/r1/R1_Platform_Infra.html](../docs/r1/R1_Platform_Infra.html).
What the platform promises to R2–R5 (DNS, secrets, metrics, images): [docs/integration/r1-interfaces.md](../docs/integration/r1-interfaces.md).

```
infra/
├── versions.env                  # ALL pinned versions (kind node digest, charts, images). Single source of truth
├── local/                        # kind-config.yaml (single), kind-config.ha.yaml (1 cp + 3 workers),
│                                 # wslconfig.example + wsl.conf.example (WSL2 VM settings)
├── k8s/
│   ├── base/                     # namespaces (cg-*) + LimitRanges (default requests/limits)
│   ├── kafka/                    # Strimzi v1: kafka.local.yaml (1 node), kafka.ha.yaml (3 brokers), PodMonitors
│   ├── storage/                  # MinIO (pgsty fork) + least-privilege users/policies, Postgres (3 DBs)
│   ├── serving/                  # MongoDB, Redis
│   ├── mlflow/                   # MLflow server (Postgres backend, artifacts proxied to the lake)
│   ├── monitoring/               # PodMonitor convention for every cg component (port named `metrics`)
│   ├── smoke/                    # FlinkDeployment + SparkApplication used by `make smoke`
│   └── generated/                # KafkaTopic CRs from contracts/kafka-topics.yaml (make gen-topics). Do not edit
├── helm-values/                  # strimzi, flink-operator, spark-operator, airflow, kube-prometheus-stack, trino
├── grafana/                      # build_dashboards.py (dashboards-as-code) → dashboards/*.json
├── images/mlflow/                # Dockerfile of cg-mlflow
├── scripts/
│   ├── doctor.sh                 # make doctor          preflight of a laptop
│   ├── create-secrets.sh         # make secrets         all Secrets from .env (generates service-user keys)
│   ├── up-local.sh               # make up / up-*       profiles; LAYOUT=single|ha
│   ├── backup.sh                 # make backup/restore  Postgres dump + MinIO data
│   ├── smoke-test.sh             # make smoke           acceptance checks per profile
│   ├── load-dashboards.sh        # make dashboards
│   ├── chaos.sh                  # make chaos-*         fault-injection demo (O8)
│   ├── build-image.sh            # make image-<x>       build + kind load
│   ├── validate_manifests.py     # make validate        labels/images/resources/no-Secrets/CRD schemas
│   ├── github-protect-main.sh    # make protect-main    INF-01
│   ├── gen_topics.py, seed_samples.py
```

## Daily use (inside WSL2 Ubuntu, no cloud: ADR-0007)

```bash
make doctor                        # once per laptop; fix every FAIL
make up                            # kind + secrets + Kafka + topics + Postgres + MinIO (~6-10 min first time)
make smoke                         # PROFILE=core by default; all checks must PASS
make up-stream   && make smoke PROFILE=stream      # R2, R3
make up-batch    && make smoke PROFILE=batch       # R4, R5   (Airflow after `make image-airflow`)
make up-serving  && make smoke PROFILE=serving     # R3, R5
make image-mlflow up-mlflow && make smoke PROFILE=mlflow
make up-monitoring && make smoke PROFILE=monitoring
make status | make down
make backup                        # before make down / risky changes → backups/<timestamp>/

# Demo machine (>= 24 GB in WSL2): 1 control plane + 3 workers, Kafka 3 brokers RF 3
make down && make up LAYOUT=ha && make smoke LAYOUT=ha
make chaos-kafka-broker            # proves acks=all writes continue while one broker is down
```

## Local endpoints

| Service | Address | Credentials |
|---|---|---|
| Kafka bootstrap | `localhost:32100` | none (plain, local only) |
| MinIO S3 / console | `http://localhost:30900` / `http://localhost:30901` | root = `CG_STORAGE__ACCESS_KEY/SECRET_KEY` in `.env` |
| Postgres | `localhost:30432` (DBs `iceberg_catalog`, `mlflow`, `airflow`) | `CG_POSTGRES__USER/PASSWORD` in `.env` |
| MongoDB / Redis | `localhost:30017` / `localhost:30379` | none (local only) |
| MLflow | `http://localhost:30500` | none |
| Grafana | `http://localhost:30300` → folder CryptoGuard | `admin` / `CG_GRAFANA_ADMIN_PASSWORD` from `.env` |
| Airflow | `http://localhost:30808` | `admin` / `admin` (chart default user, local only) |
| Trino (optional) | `localhost:30880` | none |

## Resource budget (memory of the WSL2 VM, set in %USERPROFILE%\.wslconfig)

| Profile | Approx. RAM | Who needs it |
|---|---|---|
| core | ~3 GB | everyone |
| stream (+ 1 Flink job ≈ 2.5 GB) | +3 GB | R2, R3 |
| batch (Spark job ≈ 1.5 GB, Airflow ≈ 2 GB) | +4 GB | R4, R5 |
| serving | +0.5 GB | R3, R5 |
| mlflow | +0.5 GB | R5 |
| monitoring | +1.5 GB | R1 (others optional) |

Layout `ha` adds ~1.5 GB per extra kind node + 2 more Kafka brokers (~3 GB): plan >= 24 GB for WSL2.

16 GB laptop (`memory=10GB`-`12GB` in `.wslconfig`, template `infra/local/wslconfig.example`): core + one of stream/batch + serving. Stop what you don't use:
`kubectl -n <ns> scale deploy/<x> --replicas=0`, `kubectl -n cg-stream delete flinkdeployment <x>`.

## Changing things

- New version → edit `infra/versions.env` → `make validate` (downloads the new CRDs) → `make down up smoke`.
- New topic → `contracts/kafka-topics.yaml` (contract PR) → `make gen-topics` → `kubectl apply -f infra/k8s/generated/topics.local.yaml`.
- New MinIO prefix/permission → policy JSON in `infra/k8s/storage/minio.local.yaml` → `make up` (re-runs the init Job).
- New dashboard panel → `infra/grafana/build_dashboards.py` → `make dashboards` (CI fails if the JSON is stale).
