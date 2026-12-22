#!/usr/bin/env bash
# Build a component image (context = repo root) and make it available to the cluster (INF-09).
# Usage: build-image.sh <component>
#   components: ingest | streaming | detector | normalizer | batch | airflow | serving | mlflow | mltrain
# Env:
#   TAG             image tag (default: dev, the tag every manifest uses)
#   CLUSTER         kind cluster name (default cryptoguard)
#   CLUSTER_DRIVER  kind (default: docker build + kind load) | kubeadm (BuildKit into containerd, the VPS)
set -euo pipefail

COMPONENT="${1:?component required}"
TAG="${TAG:-dev}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=../versions.env
source "$ROOT/infra/versions.env"
# shellcheck source=lib/cluster.sh
source "$ROOT/infra/scripts/lib/cluster.sh"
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
    BUILD_ARGS=("MLFLOW_VERSION=$MLFLOW_VERSION" "PYTHON_BASE_IMAGE=$PYTHON_BASE_IMAGE")
    ;;
  mltrain)                                                       # cg-batch + ml/src + MLflow client (MLlib job)
    DOCKERFILE=ml/spark.Dockerfile
    rc=0; image_exists "cg-batch:$TAG" || rc=$?
    [ "$rc" -ne 1 ] || { echo "build cg-batch:$TAG first: make image-batch"; exit 1; }
    BUILD_ARGS=("BASE_IMAGE=cg-batch:$TAG" "MLFLOW_VERSION=$MLFLOW_VERSION")
    ;;
  *) echo "unknown component: $COMPONENT"; exit 2 ;;
esac
[ -f "$ROOT/$DOCKERFILE" ] || { echo "$DOCKERFILE not found (owner has not added it yet)"; exit 1; }

IMAGE="cg-$COMPONENT:$TAG"
echo "building $IMAGE from $DOCKERFILE ($CLUSTER_DRIVER)"
image_build "$IMAGE" "$ROOT/$DOCKERFILE" "$ROOT" "${BUILD_ARGS[@]}"
image_load "$IMAGE"
