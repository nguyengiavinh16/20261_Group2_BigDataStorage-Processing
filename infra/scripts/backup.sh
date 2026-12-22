#!/usr/bin/env bash
# Backup / restore of the stateful data (INF-24). Everything lives on ONE machine now (ADR-0007): a broken WSL
# distro or `make down` would lose Postgres (Iceberg catalog, MLflow, Airflow) and the MinIO lake.
#   make backup                       → backups/<timestamp>/{postgres.sql.gz, minio-data.tar.gz, SHA256SUMS}
#   make restore BACKUP=backups/<ts>  → loads both back into a freshly created cluster (after make up)
# Tip: copy backups/<ts> to the Windows side (/mnt/c/...) or an external disk. backups/ is git-ignored.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
ACTION="${1:-backup}"
say() { printf '[%s] %s\n' "$(date '+%H:%M:%S')" "$*"; }

pg() { kubectl -n cg-storage exec -i deploy/cg-postgres -- "$@"; }
minio() { kubectl -n cg-storage exec -i deploy/cg-minio -- "$@"; }

case "$ACTION" in
  backup)
    dir="$ROOT/backups/$(date '+%Y%m%d-%H%M%S')"
    mkdir -p "$dir"
    say "Postgres → $dir/postgres.sql.gz (all databases: iceberg_catalog, mlflow, airflow)"
    pg sh -c 'pg_dumpall -U "$POSTGRES_USER" --clean --if-exists' | gzip >"$dir/postgres.sql.gz"
    say "MinIO /data → $dir/minio-data.tar.gz (bucket cg-lake incl. users/policies metadata)"
    minio tar -C /data -czf - . >"$dir/minio-data.tar.gz"
    (cd "$dir" && sha256sum ./*.gz >SHA256SUMS)
    du -sh "$dir"/*
    say "done: $dir"
    ;;
  restore)
    dir="${2:?usage: backup.sh restore backups/<timestamp>}"
    (cd "$dir" && sha256sum -c SHA256SUMS)
    say "restoring Postgres from $dir/postgres.sql.gz"
    gunzip -c "$dir/postgres.sql.gz" | pg sh -c 'psql -q -U "$POSTGRES_USER" -d postgres' >/dev/null
    say "restoring MinIO data from $dir/minio-data.tar.gz"
    minio tar -C /data -xzf - <"$dir/minio-data.tar.gz"
    kubectl -n cg-storage rollout restart deploy/cg-minio
    kubectl -n cg-storage rollout status deploy/cg-minio --timeout=300s
    say "done. Re-run 'make up' so cg-minio-init re-applies users/policies from the current .env"
    ;;
  *) echo "usage: $0 backup | restore <dir>"; exit 2 ;;
esac
