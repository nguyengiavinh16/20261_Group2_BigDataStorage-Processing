# ADR-0013: Grafana is the one place to watch the system (metrics, logs, Airflow, MLflow, alerts)
- Status: Proposed
- Date: 2026-12-22
- Deciders: R1 (platform), team to confirm

## Context
Watching the flow meant eight places: Grafana (metrics), three Flink UIs, Spark UI, Airflow, MinIO
console, MLflow, Trino, and `kubectl logs` pod by pod. Five people share one VPS (ADR-0012) and need to
see quickly whether something is broken and where, without each learning every tool.

## Decision
Grafana (kube-prometheus-stack, already installed) answers "is it healthy, and if not where":

- **Logs:** Loki single binary (`infra/k8s/monitoring/loki.yaml`, 3-day retention, filesystem PVC) fed by
  Grafana Alloy (`alloy.yaml`), which tails the pods of the cg-* namespaces through the Kubernetes API.
  Same manifests on kind and kubeadm; labels `namespace`, `pod`, `container`, `app`.
- **Airflow and MLflow:** Postgres datasources `Airflow DB` and `MLflow DB` with a read-only role
  `grafana_ro` (Job `cg-storage/cg-grafana-reader`, password from `make secrets`). No exporter, no extra
  component: the tables `dag_run`, `task_instance`, `runs`, `latest_metrics`, `registered_model_aliases`
  are read directly.
- **Dashboard `CryptoGuard · Operations (start here)`** (`infra/grafana/build_dashboards.py`, uid
  `cg-ops`): failed DAG runs, pods not ready, error log lines, latest DAG runs and failed tasks, training
  runs with PR-AUC / event recall / false alerts per day, champion and challenger aliases, links to the
  tools that act.
- **Alerts:** Grafana-managed rules provisioned from the kube-prometheus-stack values (pod restarts,
  running pod not ready, component not scraped, Kafka consumer lag, node memory, failed DAG run).
  Alertmanager stays off. The notification channel (Discord or Telegram webhook) is added once in the
  Grafana UI by R1: it is a secret and Grafana stores it encrypted.

The UIs that change things stay and are linked from the dashboard: Airflow (trigger, clear), MLflow
(compare, promote), MinIO console (browse files), Flink UI through `kubectl port-forward` (job graph,
backpressure). Trino UI is not needed day to day.

## Consequences
- Good: one URL to open first; logs survive pod restarts for 3 days; alerts without anyone watching;
  personal Grafana accounts (ADR-0012) cover all of it.
- Bad: ~0.5-1 GB more RAM (Loki + Alloy); dashboards depend on Airflow/MLflow table names (MLflow 3.18,
  Airflow 2.10: re-check on upgrades); Loki is not an archive (Bronze in MinIO is).
- Follow-up: R1 adds the contact point after the first deploy; owners of new components keep the
  `metrics` port convention (docs/integration/r1-interfaces.md) so their pods appear in both metrics and
  the "component not scraped" alert.

## Alternatives considered
- Loki and Alloy Helm charts: the Loki OSS chart moved to a community repository with a new numbering in
  2026; plain manifests with pinned images are simpler to review and validate (R05-R07).
- Airflow statsd exporter and an MLflow exporter: more components for the same answers the databases
  already hold.
