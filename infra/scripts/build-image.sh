#!/usr/bin/env bash
# Build a component image (context = repo root), then load it into the kind cluster (INF-09).
# Usage: build-image.sh <component>
#   components: ingest | streaming | detector | normalizer | batch | airflow | serving | mlflow
# Env:
#   TAG       image tag (default: dev, the tag every manifest uses)
#   CLUSTER   kind cluster name (default cryptoguard)
set -euo pipefail

COMPONENT="${1:?component required}"
CLUSTER="${CLUSTER:-cryptoguard}"
TAG="${TAG:-dev}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=../versions.env
source "$ROOT/infra/versions.env"
BUILD_ARGS=()

case "$COMPONENT" in
  ingest) DOCKERFILE=ingest/Dockerfile ;;
  streaming) DOCKERFILE=streaming/Dockerfile ;;                 # shared PyFlink image (normalizer + detector)
  detector) DOCKERFILE=streaming/detector/Dockerfile ;;         # R3's dedicated image (DET-07)
  normalizer) DOCKERFILE=streaming/normalizer/Dockerfile ;;     # if R2 adds a dedicated image
  batch) DOCKERFILE=batch/Dockerfile ;;
  airflow) DOCKERFILE=batch/airflow/Dockerfile ;;
  serving) DOCKERFILE=serving/Dockerfile ;;
  mlflow)
    DOCKERFILE=infra/images/mlflow/Dockerfile
    BUILD_ARGS=(--build-arg "MLFLOW_VERSION=$MLFLOW_VERSION" --build-arg "PYTHON_BASE_IMAGE=$PYTHON_BASE_IMAGE")
    ;;
  *) echo "unknown component: $COMPONENT"; exit 2 ;;
esac
[ -f "$ROOT/$DOCKERFILE" ] || { echo "$DOCKERFILE not found (owner has not added it yet)"; exit 1; }

IMAGE="cg-$COMPONENT:$TAG"
echo "building $IMAGE from $DOCKERFILE"
docker build "${BUILD_ARGS[@]}" \
  --label "org.opencontainers.image.revision=$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo unknown)" \
  --label "org.opencontainers.image.source=cryptoguard/$DOCKERFILE" \
  -t "$IMAGE" -f "$ROOT/$DOCKERFILE" "$ROOT"

if grep -qx "$CLUSTER" < <(kind get clusters 2>/dev/null); then
  kind load docker-image "$IMAGE" --name "$CLUSTER"
  echo "loaded $IMAGE into kind/$CLUSTER"
fi
