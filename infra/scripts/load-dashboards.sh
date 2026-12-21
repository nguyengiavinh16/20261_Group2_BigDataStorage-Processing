#!/usr/bin/env bash
# Load every CryptoGuard Grafana dashboard into Grafana as labelled ConfigMaps (INF-12).
# The kube-prometheus-stack Grafana sidecar watches label grafana_dashboard=1 in all namespaces.
# Sources: R1 platform dashboards (infra/grafana/dashboards, generated), R4 flows (batch/k8s/monitoring),
# R5 model/market (serving/grafana). Grafana "export for sharing" files (with __inputs and
# ${DS_PROMETHEUS}) are rewritten to the `datasource` variable the other dashboards use, because the
# sidecar provisions files as they are and would leave the datasource unresolved.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
NS=cg-monitoring
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

normalize() {  # normalize <in.json> <out.json>
  python3 - "$1" "$2" <<'PY'
import json, sys
src, dst = sys.argv[1], sys.argv[2]
raw = open(src, encoding="utf-8").read()
if '"__inputs"' in raw:
    raw = raw.replace("${DS_PROMETHEUS}", "${datasource}")
    d = json.loads(raw)
    d.pop("__inputs", None)
    d.pop("__requires", None)
    tl = d.setdefault("templating", {}).setdefault("list", [])
    if not any(v.get("name") == "datasource" for v in tl):
        tl.insert(0, {"name": "datasource", "label": "Prometheus", "type": "datasource",
                      "query": "prometheus", "current": {}, "hide": 0})
    raw = json.dumps(d, ensure_ascii=False, indent=1)
open(dst, "w", encoding="utf-8").write(raw)
PY
}

shopt -s nullglob
for f in "$ROOT"/infra/grafana/dashboards/*.json "$ROOT"/batch/k8s/monitoring/*.json "$ROOT"/serving/grafana/*.json; do
  base="$(basename "$f" .json)"
  base="${base%.dashboard}"
  name="dash-$base"
  normalize "$f" "$TMP/$base.json"
  kubectl -n "$NS" create configmap "$name" --from-file="$base.json=$TMP/$base.json" --dry-run=client -o yaml \
    | kubectl label --local -f - grafana_dashboard=1 app.kubernetes.io/part-of=cryptoguard -o yaml \
    | kubectl annotate --local -f - grafana_folder=CryptoGuard -o yaml \
    | kubectl apply -f - >/dev/null
  echo "loaded $name"
done
echo "Grafana: http://localhost:30300 → Dashboards → CryptoGuard"
