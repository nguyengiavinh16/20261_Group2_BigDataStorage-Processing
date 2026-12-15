# R1 operations runbook

## Fault-tolerance demo for the report (O8, INF-25)

Prepare: `make up up-stream up-serving up-monitoring`, collectors and the detector running (R2/R3), Grafana open on
"CryptoGuard · Data pipeline" and "CryptoGuard · Kafka" (time range: last 15 min).

| Step | Command | What to show / screenshot |
|---|---|---|
| 1 | `make chaos-collector` | reconnect counter +1, messages/s dips then recovers, no crash loop |
| 2 | `make chaos-flink-tm` | job back to RUNNING (time printed), restarts counter +1, alerts continue, no duplicated alert ids (idempotent sink) |
| 3 | `make chaos-kafka-broker` | `single`: Kafka unavailable while the only broker restarts, lag then drains to ~0. **`LAYOUT=ha`: the script writes 100 messages with acks=all while the broker is down** (RF 3, min ISR 2) |
| 4 | `make chaos-minio` | Flink checkpoint failures during the outage, then successful checkpoints again |

Paste the timestamped script output next to the screenshots in the report.

## Health checklist (daily during integration weeks)

```bash
make status
make smoke PROFILE=core
kubectl get events -A --field-selector type=Warning --sort-by=.lastTimestamp | tail -20
```
Grafana "Platform": pods not ready = 0, restarts (1 h) ≈ 0, node memory available > 25 %, scrape targets down = 0.

## Version bump

1. Edit `infra/versions.env` (one PR, one component at a time).
2. `make validate`: the new CRD schemas are downloaded and every manifest (all roles) is checked against them.
3. `make down && make up` + the profiles + `make smoke PROFILE=all` on one laptop.
4. Announce in the team chat; others re-create their cluster.

## Secret rotation

Edit the value in `.env` (or blank a `CG_S3USER_*` key to regenerate it) → `make secrets` → `make up` (re-runs
`cg-minio-init`, which updates the MinIO user) → restart the pods that use it (`kubectl rollout restart ...`,
FlinkDeployments: `kubectl -n cg-stream patch flinkdeployment <x> --type merge -p '{"spec":{"restartNonce":<n>}}'`).

## Common incidents

| Incident | Diagnosis | Fix |
|---|---|---|
| Kafka NotReady after laptop sleep | `kubectl -n cg-kafka get pods`, `kubectl -n cg-kafka describe kafka cg-kafka` | delete the broker pod; if PVC corrupted: `make down up` |
| Topic not Ready | `kubectl -n cg-kafka get kafkatopic <t> -o yaml` (status.conditions) | usually a config typo in the contract registry → fix + `make gen-topics` |
| FlinkDeployment stuck DEPLOYING | `kubectl -n cg-stream describe flinkdeployment <x>`, operator logs | image not loaded (`kind load`), Secret missing, or not enough memory |
| SparkApplication FAILED | `kubectl -n cg-batch describe sparkapplication <x>`, driver logs | service account `spark-operator-spark`, Secret `cg-batch-env`, memory |
| Grafana panel "No data" | Prometheus → Status → Targets | pod has no port named `metrics` or missing label `app.kubernetes.io/part-of` |
| WSL2 disk / memory full | `df -h /`, `free -g`, Windows: size of `ext4.vhdx` | `docker system prune`, delete old images, `make backup` then `make down up`; raise `memory=` in `.wslconfig` |
| Laptop slept / rebooted | `kubectl get nodes` | `docker start cryptoguard-control-plane` (and workers on `ha`); pods recover by themselves |
