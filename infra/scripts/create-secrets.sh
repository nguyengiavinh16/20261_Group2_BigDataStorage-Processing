#!/usr/bin/env bash
# Create/refresh every Kubernetes Secret the platform and the other roles rely on (INF-05).
# Values come from an env file (default: .env, git-ignored). Missing service-user secrets are generated once
# (random, alphanumeric) and written back to that file so host runs and in-cluster runs share the same values.
#
# Usage: create-secrets.sh [--env-file PATH]
#   MinIO root + one least-privilege MinIO user per role (policies in infra/k8s/storage/minio.local.yaml).
#   Everything runs on the team members' machines (WSL2 + kind, ADR-0007): there is no cloud profile.
#
# Secret catalogue (keep in sync with docs/integration/r1-interfaces.md):
#   cg-storage/cg-minio                 MINIO_ROOT_USER, MINIO_ROOT_PASSWORD
#   cg-storage/cg-minio-users           <ROLE>_SECRET_KEY for ingest|stream|batch|mlflow|trino
#   cg-storage/cg-postgres              POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB
#   cg-ingest/cg-ingest-env             CG_STORAGE__*, AWS_*                    (R2 archiver/replay)
#   cg-stream/cg-detector-checkpoints   AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY (R3, name fixed by DET-07)
#   cg-stream/cg-stream-env             CG_STORAGE__*, AWS_*                    (R2 normalizer, any Flink job)
#   cg-batch/cg-batch-env               CG_STORAGE__ACCESS_KEY/SECRET_KEY/BUCKET, CG_POSTGRES__PASSWORD/USER (R4, name fixed by BAT-02)
#   cg-batch/cg-mlflow-env              AWS_*, MLFLOW_S3_ENDPOINT_URL, MLFLOW_BACKEND_STORE_URI (MLflow server)
#   cg-batch/airflow-metadata           connection   (Airflow chart data.metadataSecretName)
#   cg-batch/airflow-webserver-secret   webserver-secret-key (Airflow chart webserverSecretKeySecretName)
#   cg-serving/cg-trino-env             AWS_*, CG_POSTGRES__*  (Trino Iceberg catalog, optional profile)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
ENV_FILE="$ROOT/.env"
while [ $# -gt 0 ]; do
  case "$1" in
    --env-file) ENV_FILE="$2"; shift 2 ;;
    *) echo "unknown arg $1"; exit 2 ;;
  esac
done

# Logs go to stderr: ensure() runs inside $(...) and its stdout is the secret value.
log() { printf '\033[1;34m[secrets]\033[0m %s\n' "$*" >&2; }

if [ ! -f "$ENV_FILE" ]; then
  cp "$ROOT/.env.example" "$ENV_FILE"
  log "created $ENV_FILE from .env.example"
fi

# Read KEY=VALUE from the env file without executing it.
envget() {
  local key="$1" default="${2:-}" line
  line=$(grep -E "^${key}=" "$ENV_FILE" | tail -n 1 || true)
  if [ -n "$line" ]; then printf '%s' "${line#*=}" | sed -e 's/^"//' -e 's/"$//'; else printf '%s' "$default"; fi
}

random_secret() { LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c 32; }

# Return the value of KEY, generating + persisting it when empty.
ensure() {
  local key="$1" value
  value=$(envget "$key")
  if [ -z "$value" ]; then
    value=$(random_secret)
    if grep -qE "^${key}=" "$ENV_FILE"; then
      sed -i "s|^${key}=.*|${key}=${value}|" "$ENV_FILE"     # fill the empty placeholder from .env.example
    else
      printf '\n%s=%s\n' "$key" "$value" >>"$ENV_FILE"
    fi
    log "generated $key (stored in $(basename "$ENV_FILE"))"
  fi
  printf '%s' "$value"
}

# kubectl apply a generic secret from KEY=VALUE pairs (idempotent, values never printed).
apply_secret() {
  local ns="$1" name="$2"; shift 2
  local args=()
  for kv in "$@"; do args+=("--from-literal=$kv"); done
  kubectl -n "$ns" create secret generic "$name" "${args[@]}" --dry-run=client -o yaml \
    | kubectl label --local -f - app.kubernetes.io/part-of=cryptoguard app.kubernetes.io/managed-by=cg-create-secrets -o yaml \
    | kubectl apply -f - >/dev/null
  log "secret $ns/$name"
}

kubectl apply -f "$ROOT/infra/k8s/base/namespaces.yaml" >/dev/null

PG_USER=$(envget CG_POSTGRES__USER cg)
PG_PASS=$(envget CG_POSTGRES__PASSWORD)
[ -n "$PG_PASS" ] || { echo "CG_POSTGRES__PASSWORD is empty in $ENV_FILE"; exit 1; }
PG_URI_BASE="postgresql://${PG_USER}:${PG_PASS}@cg-postgres.cg-storage:5432"

S3_ENDPOINT=http://cg-minio.cg-storage:9000
BUCKET=cg-lake
ROOT_USER=$(envget CG_STORAGE__ACCESS_KEY cgadmin)
ROOT_PASS=$(envget CG_STORAGE__SECRET_KEY)
[ ${#ROOT_PASS} -ge 8 ] || { echo "CG_STORAGE__SECRET_KEY must be >= 8 chars (MinIO rule)"; exit 1; }
declare -A KEY SECRET
for role in ingest stream batch mlflow trino; do
  up=$(echo "$role" | tr '[:lower:]' '[:upper:]')
  KEY[$role]="cg-$role"
  SECRET[$role]=$(ensure "CG_S3USER_${up}_SECRET")
done

apply_secret cg-storage cg-minio "MINIO_ROOT_USER=$ROOT_USER" "MINIO_ROOT_PASSWORD=$ROOT_PASS"
apply_secret cg-storage cg-minio-users \
  "INGEST_SECRET_KEY=${SECRET[ingest]}" "STREAM_SECRET_KEY=${SECRET[stream]}" \
  "BATCH_SECRET_KEY=${SECRET[batch]}" "MLFLOW_SECRET_KEY=${SECRET[mlflow]}" "TRINO_SECRET_KEY=${SECRET[trino]}"
apply_secret cg-storage cg-postgres "POSTGRES_USER=$PG_USER" "POSTGRES_PASSWORD=$PG_PASS" "POSTGRES_DB=cg"

s3_env() {  # role → CG_STORAGE__* + AWS_* pairs
  local r="$1"
  echo "CG_STORAGE__ACCESS_KEY=${KEY[$r]}" "CG_STORAGE__SECRET_KEY=${SECRET[$r]}" \
       "CG_STORAGE__ENDPOINT=$S3_ENDPOINT" "CG_STORAGE__BUCKET=$BUCKET" \
       "AWS_ACCESS_KEY_ID=${KEY[$r]}" "AWS_SECRET_ACCESS_KEY=${SECRET[$r]}"
}

# shellcheck disable=SC2046  # word splitting of s3_env output is intended (values are alphanumeric)
apply_secret cg-ingest cg-ingest-env $(s3_env ingest)
apply_secret cg-stream cg-detector-checkpoints "AWS_ACCESS_KEY_ID=${KEY[stream]}" "AWS_SECRET_ACCESS_KEY=${SECRET[stream]}"
# shellcheck disable=SC2046
apply_secret cg-stream cg-stream-env $(s3_env stream)
apply_secret cg-batch cg-batch-env \
  "CG_STORAGE__ACCESS_KEY=${KEY[batch]}" "CG_STORAGE__SECRET_KEY=${SECRET[batch]}" "CG_STORAGE__BUCKET=$BUCKET" \
  "CG_POSTGRES__USER=$PG_USER" "CG_POSTGRES__PASSWORD=$PG_PASS"
apply_secret cg-batch cg-mlflow-env \
  "AWS_ACCESS_KEY_ID=${KEY[mlflow]}" "AWS_SECRET_ACCESS_KEY=${SECRET[mlflow]}" \
  "MLFLOW_S3_ENDPOINT_URL=$S3_ENDPOINT" "MLFLOW_BACKEND_STORE_URI=${PG_URI_BASE}/mlflow"
apply_secret cg-batch airflow-metadata "connection=${PG_URI_BASE}/airflow"
apply_secret cg-batch airflow-webserver-secret "webserver-secret-key=$(ensure CG_AIRFLOW_WEBSERVER_SECRET)"
# Grafana admin (kube-prometheus-stack reads it through grafana.admin.existingSecret)
apply_secret cg-monitoring cg-grafana-admin "admin-user=admin" "admin-password=$(ensure CG_GRAFANA_ADMIN_PASSWORD)"
# Read-only Postgres role grafana_ro (Job cg-storage/cg-grafana-reader) and the Grafana side of it
GRAFANA_PG=$(ensure CG_GRAFANA_PG_PASSWORD)
apply_secret cg-storage cg-grafana-pg "GRAFANA_PG_PASSWORD=$GRAFANA_PG"
apply_secret cg-monitoring cg-grafana-datasources "GF_PG_RO_PASSWORD=$GRAFANA_PG"
apply_secret cg-serving cg-trino-env \
  "AWS_ACCESS_KEY_ID=${KEY[trino]}" "AWS_SECRET_ACCESS_KEY=${SECRET[trino]}" \
  "CG_POSTGRES__USER=$PG_USER" "CG_POSTGRES__PASSWORD=$PG_PASS"

log "done. Rotate: edit $(basename "$ENV_FILE"), re-run, re-run cg-minio-init (make up), restart the pods."
