#!/usr/bin/env bash
# Deploy the application layer (R2–R5) on top of the platform that `make up-all` installed.
# Usage: deploy-apps.sh <images|realtime|batch|all|status|down>
#   images    build every app image (kind: + kind load; kubeadm: straight into containerd) (ingest streaming detector serving batch mltrain airflow)
#   realtime  serving (API + sinks) -> Flink normalizer + detector (+ suspended replay) -> collectors + archiver
#   batch     Iceberg DDL (SparkApplication, waits COMPLETED) -> Spark streaming lakehouse (stream-trades)
#   all       realtime + batch
#   status    app pods, FlinkDeployments, SparkApplications
#   down      delete everything this script applies (data in Kafka/MinIO/Mongo is kept)
# Order matters: consumers (sink, normalizer, detector) start before producers (collectors), so no
# topic is read from `latest` after its first messages were written.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
CMD="${1:-}"
IMAGES=(ingest streaming detector serving batch mltrain airflow)   # mltrain is built FROM batch

log() { printf '\033[1;34m[deploy]\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m[deploy]\033[0m %s\n' "$*" >&2; exit 1; }
apply() { log "apply ${1#"$ROOT"/}"; kubectl apply -f "$1" >/dev/null; }

wait_for() {  # wait_for <seconds> <expected> <command...>: poll until the command prints <expected>
  local timeout="$1" want="$2"; shift 2
  local end=$((SECONDS + timeout)) got=""
  while [ $SECONDS -lt $end ]; do
    got=$("$@" 2>/dev/null || true)
    [ "$got" = "$want" ] && return 0
    case "$got" in FAILED|ERROR|SUBMISSION_FAILED) die "state $got: $*" ;; esac
    sleep 5
  done
  die "timeout after ${timeout}s, last state '${got:-<none>}': $*"
}

need() {  # need <namespace> <kind> <name>: fail early with the platform step that creates it
  kubectl -n "$1" get "$2" "$3" >/dev/null 2>&1 || die "missing $2 $1/$3 -> run: $4"
}

preflight() {
  command -v kubectl >/dev/null || die "kubectl not found (make doctor)"
  kubectl cluster-info >/dev/null 2>&1 || die "no cluster (make up-all)"
  need cg-ingest secret cg-ingest-env "make secrets"
  need cg-stream secret cg-stream-env "make secrets"
  need cg-stream secret cg-detector-checkpoints "make secrets"
  need cg-batch secret cg-batch-env "make secrets"
  need cg-kafka kafka cg-kafka "make up"
  need cg-serving service cg-mongo "make up-serving"
  need cg-serving service cg-redis "make up-serving"
}

flink_state() { kubectl -n cg-stream get flinkdeployment "$1" -o jsonpath='{.status.jobStatus.state}'; }
spark_state() { kubectl -n cg-batch get sparkapplication "$1" -o jsonpath='{.status.applicationState.state}'; }

images() {
  for c in "${IMAGES[@]}"; do log "image cg-$c:dev"; bash "$ROOT/infra/scripts/build-image.sh" "$c"; done
}

realtime() {
  preflight
  kubectl get crd flinkdeployments.flink.apache.org >/dev/null 2>&1 || die "Flink operator missing -> make up-stream"
  apply "$ROOT/serving/k8s/local.yaml"
  for d in cg-api cg-sink-live cg-sink-replay; do
    kubectl -n cg-serving rollout status "deploy/$d" --timeout=300s >/dev/null || die "deploy/$d not ready"
  done
  apply "$ROOT/streaming/k8s/normalizer.flinkdeployment.yaml"
  apply "$ROOT/streaming/k8s/detector.flinkdeployment.yaml"
  apply "$ROOT/streaming/k8s/detector-replay.flinkdeployment.yaml"   # spec.job.state: suspended
  log "waiting for Flink jobs (first start pulls the S3 plugin and Python deps: a few minutes)"
  wait_for 600 RUNNING flink_state cg-normalizer
  wait_for 600 RUNNING flink_state cg-detector
  for f in collector.yaml collector-eth.yaml archiver.yaml; do apply "$ROOT/ingest/k8s/$f"; done
  for d in $(kubectl -n cg-ingest get deploy -o name); do
    kubectl -n cg-ingest rollout status "$d" --timeout=300s >/dev/null || die "$d not ready"
  done
  log "realtime flow up: terminal http://localhost:30800/terminal/  ·  Grafana http://localhost:30300"
}

batch() {
  preflight
  kubectl get crd sparkapplications.sparkoperator.k8s.io >/dev/null 2>&1 || die "Spark operator missing -> make up-batch"
  kubectl -n cg-batch delete sparkapplication cg-apply-ddl --ignore-not-found >/dev/null
  apply "$ROOT/batch/k8s/apply-ddl.sparkapplication.yaml"
  log "waiting for Iceberg DDL (idempotent: CREATE IF NOT EXISTS)"
  wait_for 900 COMPLETED spark_state cg-apply-ddl
  apply "$ROOT/batch/k8s/stream-trades.sparkapplication.yaml"
  wait_for 600 RUNNING spark_state cg-stream-trades
  apply "$ROOT/batch/k8s/monitoring/flow-exporter.yaml"   # R4 flow metrics (Kafka offsets, Iceberg rows)
  if kubectl -n cg-batch get deploy -l component=scheduler -o name 2>/dev/null | grep -q .; then
    log "Airflow is up: unpause/trigger DAGs at http://localhost:30808 (binance_vision_daily, labels_refresh, aws_eth_transfers_daily)"
  else
    log "Airflow not installed: make image-airflow && make up-batch, then trigger the DAGs"
  fi
}

status() {
  kubectl get pods -A -l app.kubernetes.io/part-of=cryptoguard -o wide 2>/dev/null | grep -E 'NAMESPACE|cg-(ingest|stream|batch|serving)' || true
  kubectl -n cg-stream get flinkdeployments 2>/dev/null || true
  kubectl -n cg-batch get sparkapplications 2>/dev/null || true
}

down() {
  for f in archiver.yaml collector-eth.yaml collector.yaml; do kubectl delete -f "$ROOT/ingest/k8s/$f" --ignore-not-found >/dev/null || true; done
  for f in detector-replay detector normalizer; do kubectl delete -f "$ROOT/streaming/k8s/$f.flinkdeployment.yaml" --ignore-not-found >/dev/null || true; done
  kubectl delete -f "$ROOT/batch/k8s/stream-trades.sparkapplication.yaml" --ignore-not-found >/dev/null || true
  kubectl delete -f "$ROOT/batch/k8s/monitoring/flow-exporter.yaml" --ignore-not-found >/dev/null || true
  kubectl delete -f "$ROOT/serving/k8s/local.yaml" --ignore-not-found >/dev/null || true
  log "apps removed (Kafka topics, MinIO, Mongo, Redis data kept)"
}

case "$CMD" in
  images) images ;;
  realtime) realtime ;;
  batch) batch ;;
  all) realtime; batch ;;
  status) status ;;
  down) down ;;
  *) sed -n '2,11p' "$0" >&2; exit 2 ;;
esac
