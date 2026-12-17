#!/usr/bin/env bash
# Load infra/grafana/dashboards/*.json into Grafana as labelled ConfigMaps (INF-12).
# The kube-prometheus-stack Grafana sidecar watches label grafana_dashboard=1 in all namespaces.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
NS=cg-monitoring

for f in "$ROOT"/infra/grafana/dashboards/*.json; do
  name="dash-$(basename "$f" .json)"
  kubectl -n "$NS" create configmap "$name" --from-file="$(basename "$f")=$f" --dry-run=client -o yaml \
    | kubectl label --local -f - grafana_dashboard=1 app.kubernetes.io/part-of=cryptoguard -o yaml \
    | kubectl annotate --local -f - grafana_folder=CryptoGuard -o yaml \
    | kubectl apply -f - >/dev/null
  echo "loaded $name"
done
echo "Grafana: http://localhost:30300 → Dashboards → CryptoGuard"
