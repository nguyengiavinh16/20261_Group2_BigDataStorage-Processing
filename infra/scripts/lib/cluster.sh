#!/usr/bin/env bash
# Cluster driver helpers shared by up-local.sh, build-image.sh and doctor.sh (INF-03, INF-09, ADR-0012).
#   CLUSTER_DRIVER=kind     (default) laptops: kind nodes run in Docker inside WSL2
#   CLUSTER_DRIVER=kubeadm  the VPS: kubeadm + containerd on the host, images built by BuildKit straight
#                           into containerd's k8s.io namespace. No Docker, no registry.
# Source it after infra/versions.env. Every function only reads CLUSTER, TAG and the variables below.
# shellcheck shell=bash

CLUSTER_DRIVER="${CLUSTER_DRIVER:-kind}"
CLUSTER="${CLUSTER:-cryptoguard}"
# BuildKit daemon installed by infra/vps/bootstrap-node.sh (socket group cg-build)
BUILDKIT_HOST="${BUILDKIT_HOST:-unix:///run/buildkit/buildkitd.sock}"
export BUILDKIT_HOST

case "$CLUSTER_DRIVER" in
  kind | kubeadm) ;;
  *) echo "CLUSTER_DRIVER must be kind or kubeadm (got '$CLUSTER_DRIVER')" >&2; exit 2 ;;
esac

# Tools a driver needs on this machine (make doctor prints the same list).
cluster_tools() {
  case "$CLUSTER_DRIVER" in
    kind) echo "docker kind kubectl helm" ;;
    kubeadm) echo "kubectl helm buildctl" ;;
  esac
}

# The CRI stores `cg-x:dev` as docker.io/library/cg-x:dev: manifests keep the short name.
cluster_image_ref() { echo "docker.io/library/$1"; }

cluster_exists() {
  case "$CLUSTER_DRIVER" in
    kind) grep -qx "$CLUSTER" < <(kind get clusters 2>/dev/null) ;;
    kubeadm) kubectl get --raw /readyz >/dev/null 2>&1 ;;
  esac
}

# kind: switch to its context. kubeadm: keep the current context (admin.conf for R1, a personal
# kubeconfig for everyone else, see infra/vps/users.sh).
cluster_use_context() {
  case "$CLUSTER_DRIVER" in
    kind) kubectl config use-context "kind-$CLUSTER" >/dev/null ;;
    kubeadm) : ;;
  esac
}

# image_exists <name:tag> -> 0 present, 1 missing, 2 cannot tell (kubeadm without sudo rights).
image_exists() {
  case "$CLUSTER_DRIVER" in
    kind) docker image inspect "$1" >/dev/null 2>&1 ;;
    kubeadm)
      sudo -n true 2>/dev/null || return 2
      sudo -n crictl inspecti "$(cluster_image_ref "$1")" >/dev/null 2>&1
      ;;
  esac
}

# image_build <image> <dockerfile> <context> [KEY=VALUE build args...]
image_build() {
  local image="$1" dockerfile="$2" context="$3"
  shift 3
  local revision source
  revision=$(git -C "$context" rev-parse --short HEAD 2>/dev/null || echo unknown)
  source="cryptoguard/${dockerfile#"$context"/}"
  case "$CLUSTER_DRIVER" in
    kind)
      local args=()
      for kv in "$@"; do args+=(--build-arg "$kv"); done
      docker build "${args[@]}" \
        --label "org.opencontainers.image.revision=$revision" \
        --label "org.opencontainers.image.source=$source" \
        -t "$image" -f "$dockerfile" "$context"
      ;;
    kubeadm)
      # containerd worker in namespace k8s.io: the result is what the kubelet runs (no load step), and
      # FROM cg-batch:dev resolves to the image already there (mltrain). unpack=true prepares the
      # snapshot so that imagePullPolicy: Never starts the pod at once.
      local opts=()
      for kv in "$@"; do opts+=(--opt "build-arg:$kv"); done
      buildctl build --frontend dockerfile.v0 \
        --local context="$context" --local dockerfile="$(dirname "$dockerfile")" \
        --opt filename="$(basename "$dockerfile")" "${opts[@]}" \
        --opt "label:org.opencontainers.image.revision=$revision" \
        --opt "label:org.opencontainers.image.source=$source" \
        --output "type=image,name=$(cluster_image_ref "$image"),unpack=true"
      ;;
  esac
}

# image_load <image>: make a built image visible to the cluster nodes.
image_load() {
  case "$CLUSTER_DRIVER" in
    kind)
      cluster_exists || return 0
      kind load docker-image "$1" --name "$CLUSTER"
      echo "loaded $1 into kind/$CLUSTER"
      ;;
    kubeadm) echo "$1 is in containerd (k8s.io), nothing to load" ;;
  esac
}
