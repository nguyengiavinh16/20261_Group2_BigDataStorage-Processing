#!/usr/bin/env bash
# Bring up the platform by profile (INF-03..11). Idempotent: safe to re-run. No cloud (ADR-0007).
# Usage: [CLUSTER_DRIVER=kind|kubeadm] [LAYOUT=single|ha] up-local.sh core|stream|batch|serving|mlflow|monitoring|trino|all
#   CLUSTER_DRIVER=kind (default) creates the kind cluster inside WSL2 on first run
#   CLUSTER_DRIVER=kubeadm        uses the cluster made by infra/vps/bootstrap-node.sh on the VPS (ADR-0012)
#   LAYOUT=single (default) 1 kind node, Kafka 1 broker: every laptop (16 GB)
#   LAYOUT=ha               1 control plane + 3 workers, Kafka 3 brokers RF=3: demo machine (>= 24 GB for WSL2)
#   core        kind + namespaces + LimitRanges + Secrets + Strimzi/Kafka + topics + Postgres + MinIO (+ users)
#   stream      + Flink Kubernetes Operator (watches cg-stream, creates SA `flink`)
#   batch       + Spark Operator (+ Airflow when image cg-airflow:dev exists)
#   serving     + MongoDB + Redis
#   mlflow      + MLflow server (needs core + image cg-mlflow:dev)
#   monitoring  + kube-prometheus-stack + Loki/Alloy (logs) + PodMonitors + Grafana dashboards and alert rules
#   trino       + Trino on the Iceberg catalog (optional)
# Versions: infra/versions.env (never hard-code a version here).
set -euo pipefail

PROFILE="${1:-core}"
LAYOUT="${LAYOUT:-single}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
K8S="$ROOT/infra/k8s"
VALUES="$ROOT/infra/helm-values"
# shellcheck source=../versions.env
source "$ROOT/infra/versions.env"
# shellcheck source=lib/cluster.sh
source "$ROOT/infra/scripts/lib/cluster.sh"

case "$LAYOUT" in
  single) KIND_CONFIG="$ROOT/infra/local/kind-config.yaml"; KAFKA="$K8S/kafka/kafka.local.yaml"
          TOPICS="$K8S/generated/topics.local.yaml"; WORKERS=0 ;;
  ha)     KIND_CONFIG="$ROOT/infra/local/kind-config.ha.yaml"; KAFKA="$K8S/kafka/kafka.ha.yaml"
          TOPICS="$K8S/generated/topics.ha.yaml"; WORKERS=3 ;;
  *) echo "LAYOUT must be single or ha"; exit 2 ;;
esac

log() { printf '\n\033[1;34m[up-local:%s/%s]\033[0m %s\n' "$PROFILE" "$LAYOUT" "$*"; }
warn() { printf '\033[1;33m[warn]\033[0m %s\n' "$*"; }
need() { command -v "$1" >/dev/null || { echo "missing tool: $1 (run: make doctor)"; exit 1; }; }

for tool in $(cluster_tools); do need "$tool"; done

has_image() {  # has_image <component>: 0 built, 1 missing, 2 cannot tell (kubeadm without sudo)
  local rc=0
  image_exists "cg-$1:dev" || rc=$?
  [ "$rc" -ne 2 ] || warn "cannot check cg-$1:dev without sudo; assuming it was built (make image-$1)"
  [ "$rc" -ne 1 ]
}

load_image() {  # make a locally built image available to the nodes
  has_image "$1" || { echo "build first: make image-$1"; exit 1; }
  image_load "cg-$1:dev"
}

ensure_cluster() {
  if [ "$CLUSTER_DRIVER" = kubeadm ]; then
    cluster_exists || { echo "no reachable cluster: run 'sudo infra/vps/bootstrap-node.sh all' first (docs/vps-setup.md)"; exit 1; }
    kubectl get storageclass -o jsonpath='{.items[?(@.metadata.annotations.storageclass\.kubernetes\.io/is-default-class=="true")].metadata.name}' \
      | grep -q . || { echo "no default StorageClass: run 'sudo infra/vps/bootstrap-node.sh addons'"; exit 1; }
  elif ! cluster_exists; then
    local have; have=$(kind version | grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+' | head -1)
    [ "$have" = "$KIND_VERSION" ] || warn "kind $have != pinned $KIND_VERSION (works, but report issues with the pinned one)"
    log "creating kind cluster $CLUSTER ($KIND_NODE_IMAGE, layout $LAYOUT)"
    kind create cluster --name "$CLUSTER" --image "$KIND_NODE_IMAGE" --config "$KIND_CONFIG"
  fi
  cluster_use_context
  local have_workers
  have_workers=$(kubectl get nodes --no-headers -l '!node-role.kubernetes.io/control-plane' 2>/dev/null | wc -l)
  if [ "$have_workers" -ne "$WORKERS" ]; then
    echo "existing cluster has $have_workers worker(s) but LAYOUT=$LAYOUT expects $WORKERS:" \
         "kind -> 'make down' first; kubeadm -> LAYOUT=single, or 'kubeadm join' $WORKERS worker nodes"
    exit 1
  fi
  kubectl apply -f "$K8S/base/namespaces.yaml" -f "$K8S/base/limitranges.yaml" >/dev/null
}

up_core() {
  ensure_cluster
  log "secrets (values from .env; missing service-user keys are generated)"
  bash "$ROOT/infra/scripts/create-secrets.sh"

  log "Strimzi operator $STRIMZI_VERSION (helm, OCI chart)"
  helm upgrade --install strimzi "$STRIMZI_CHART" --version "$STRIMZI_VERSION" \
    -n cg-kafka -f "$VALUES/strimzi.yaml" --wait --timeout 5m

  log "Kafka ($(basename "$KAFKA")) + topics generated from contracts/kafka-topics.yaml"
  kubectl apply -f "$KAFKA"
  kubectl -n cg-kafka wait kafka/cg-kafka --for=condition=Ready --timeout=900s
  kubectl apply -f "$TOPICS" >/dev/null
  kubectl -n cg-kafka wait kafkatopic --all --for=condition=Ready --timeout=180s >/dev/null

  log "Postgres + MinIO (+ bucket, least-privilege users and policies)"
  kubectl apply -f "$K8S/storage/postgres.local.yaml"
  kubectl -n cg-storage delete job cg-minio-init --ignore-not-found >/dev/null
  kubectl apply -f "$K8S/storage/minio.local.yaml"
  kubectl -n cg-storage rollout status deploy/cg-postgres --timeout=300s
  kubectl -n cg-storage rollout status deploy/cg-minio --timeout=300s
  kubectl -n cg-storage wait --for=condition=complete job/cg-minio-init --timeout=300s
}

up_stream() {
  ensure_cluster
  log "Flink Kubernetes Operator $FLINK_OPERATOR_VERSION (webhook off, watches cg-stream)"
  helm repo add flink-operator-repo "$FLINK_OPERATOR_REPO" --force-update >/dev/null
  helm upgrade --install flink-kubernetes-operator flink-operator-repo/flink-kubernetes-operator \
    --version "$FLINK_OPERATOR_VERSION" -n cg-stream -f "$VALUES/flink-operator.yaml" --wait --timeout 5m
  kubectl -n cg-stream get serviceaccount flink >/dev/null && log "service account cg-stream/flink ready (R3 FlinkDeployments)"
}

up_batch() {
  ensure_cluster
  log "Spark Operator $SPARK_OPERATOR_VERSION (jobs in cg-batch, SA spark-operator-spark)"
  helm repo add spark-operator https://kubeflow.github.io/spark-operator --force-update >/dev/null
  helm upgrade --install spark-operator spark-operator/spark-operator --version "$SPARK_OPERATOR_VERSION" \
    -n cg-batch -f "$VALUES/spark-operator.yaml" --wait --timeout 10m   # first image pull on a fresh node is slow

  if has_image airflow; then
    log "Airflow chart $AIRFLOW_CHART_VERSION (image cg-airflow:dev)"
    load_image airflow
    helm repo add apache-airflow https://airflow.apache.org --force-update >/dev/null
    local extra=()
    # VPS: no shared admin/admin user (personal accounts via infra/vps/users.sh apps)
    [ "$CLUSTER_DRIVER" = kubeadm ] && extra+=(-f "$VALUES/airflow.vps.yaml")
    # R4 owns the DAG runtime env; layer it when present (match point, docs/integration/r1-interfaces.md)
    [ -f "$ROOT/batch/airflow/airflow.cg-env.local.yaml" ] && extra+=(-f "$ROOT/batch/airflow/airflow.cg-env.local.yaml")
    helm upgrade --install airflow apache-airflow/airflow --version "$AIRFLOW_CHART_VERSION" -n cg-batch \
      -f "$VALUES/airflow.local.yaml" "${extra[@]}" --wait --timeout 15m
    if [ -f "$ROOT/batch/k8s/airflow-spark-submit.rbac.yaml" ]; then
      kubectl apply -f "$ROOT/batch/k8s/airflow-spark-submit.rbac.yaml"
    fi
  else
    warn "SKIP Airflow: build it first with 'make image-airflow' (INF-10)"
  fi
}

up_serving() {
  ensure_cluster
  log "MongoDB + Redis"
  kubectl apply -f "$K8S/serving/mongodb.local.yaml" -f "$K8S/serving/redis.local.yaml"
  kubectl -n cg-serving rollout status deploy/cg-mongo --timeout=300s
  kubectl -n cg-serving rollout status deploy/cg-redis --timeout=300s
}

up_mlflow() {
  ensure_cluster
  load_image mlflow
  log "MLflow $MLFLOW_VERSION (backend Postgres/mlflow, artifacts s3://cg-lake/mlflow)"
  kubectl apply -f "$K8S/mlflow/mlflow.yaml"
  kubectl -n cg-batch rollout status deploy/cg-mlflow --timeout=300s
}

up_monitoring() {
  ensure_cluster
  log "kube-prometheus-stack $KPS_CHART_VERSION"
  helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update >/dev/null
  local extra=()
  [ "$CLUSTER_DRIVER" = kubeadm ] && extra+=(-f "$VALUES/kube-prometheus-stack.vps.yaml")
  helm upgrade --install kps prometheus-community/kube-prometheus-stack --version "$KPS_CHART_VERSION" \
    -n cg-monitoring -f "$VALUES/kube-prometheus-stack.local.yaml" "${extra[@]}" --wait --timeout 10m
  log "Loki + Alloy (pod logs in Grafana) and read-only Postgres role for the Airflow/MLflow datasources"
  kubectl apply -f "$K8S/monitoring/loki.yaml" -f "$K8S/monitoring/alloy.yaml"
  kubectl -n cg-storage delete job cg-grafana-reader --ignore-not-found >/dev/null
  kubectl apply -f "$K8S/storage/grafana-reader.job.yaml"
  kubectl -n cg-monitoring rollout status deploy/cg-loki --timeout=300s
  kubectl -n cg-monitoring rollout status deploy/cg-alloy --timeout=300s
  kubectl -n cg-storage wait --for=condition=complete job/cg-grafana-reader --timeout=300s \
    || warn "grafana_ro not created yet (is core up?): Airflow DB / MLflow DB panels stay empty"
  log "PodMonitors (Strimzi + cg components convention) and dashboards"
  kubectl apply -f "$K8S/kafka/podmonitors.yaml" -f "$K8S/monitoring/cg-components.podmonitor.yaml"
  bash "$ROOT/infra/scripts/load-dashboards.sh"
}

up_trino() {
  ensure_cluster
  log "Trino chart $TRINO_CHART_VERSION (catalog cg = Iceberg JDBC, read-only MinIO user)"
  helm repo add trino https://trinodb.github.io/charts --force-update >/dev/null
  helm upgrade --install trino trino/trino --version "$TRINO_CHART_VERSION" -n cg-serving \
    -f "$VALUES/trino.local.yaml" --wait --timeout 10m
}

case "$PROFILE" in
  core) up_core ;;
  stream) up_stream ;;
  batch) up_batch ;;
  serving) up_serving ;;
  mlflow) up_mlflow ;;
  monitoring) up_monitoring ;;
  trino) up_trino ;;
  all) up_core; up_stream; up_batch; up_serving; up_monitoring ;;
  *) echo "unknown profile: $PROFILE (core|stream|batch|serving|mlflow|monitoring|trino|all)"; exit 2 ;;
esac
log "done. Next: make status · make smoke PROFILE=$PROFILE LAYOUT=$LAYOUT"
