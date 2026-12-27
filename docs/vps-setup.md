# Run the whole flow on one Linux VPS: kubeadm + containerd, no Docker

Upstream Kubernetes installed with kubeadm on one rented VPS (ADR-0012). Same manifests and `make`
targets as the laptops (`docs/local-setup.md`, kind); the switch is `CLUSTER_DRIVER=kubeadm`.
Team access: `infra/vps/users.sh` creates the personal Linux, Kubernetes, Grafana, Airflow and MinIO accounts
(sections 3 and 4); everyone reaches the UIs through SSH tunnels.

| | Minimum | Recommended (one week of data) |
|---|---|---|
| Plan (Contabo) | Cloud VPS 8: 8 vCPU, 24 GB, NVMe (run realtime and batch one after the other) | **Cloud VPS 12: 12 vCPU, 48 GB, 200 GB NVMe** |
| Region | EU | EU (Germany). **Not US**: Binance.com refuses US IP addresses |
| OS | Ubuntu 24.04 | Ubuntu 24.04 |

One week of BTC/ETH on 4 exchanges is ~80 GB on disk (Kafka ~12, Bronze ~7, Iceberg ~6, history ~4,
Mongo/checkpoints/Prometheus ~8, images ~30, OS ~15).

## 0. Before anything else: check the flow offline

On any machine with the dev venv (`make dev-install`): `make e2e-offline`. It runs captured exchange
frames through collectors → normalizer → Bronze/Silver parser → detector → sink → API and fails if a
hand-off between roles breaks. No cluster needed.

## 1. First login (root, once)

```bash
apt-get update && apt-get -y upgrade && apt-get -y install git make
curl -s https://api.binance.com/api/v3/ping          # must print {} (HTTP 451 = region blocked)
git clone -b infra/kubeadm https://github.com/nguyengiavinh16/20261_Group2_BigDataStorage-Processing.git /opt/cryptoguard
cd /opt/cryptoguard
infra/vps/users.sh add r1 /root/r1.pub                # R1's own account first (key copied to /root)
passwd r1                                             # the password sudo asks for
chown -R r1:r1 /opt/cryptoguard                       # one checkout: root runs the scripts, r1 runs make
```

No VPN: the team reaches the UIs through SSH tunnels. Only port 22 is public.

## 2. Kubernetes node (root, once, ~10 min)

```bash
cd /opt/cryptoguard
infra/vps/bootstrap-node.sh all      # prereqs, containerd, kubeadm/kubelet/kubectl, BuildKit, init, CNI + storage
infra/vps/bootstrap-node.sh harden   # SSH keys only, no root login, tunnel limits, fail2ban, ufw 22 + pod network (refuses if r1 lacks a key)
```

`bootstrap-node.sh` stops on a download 404 or a checksum mismatch: bump the version in
`infra/versions.env` (the release page lists the current one) and run the same step again. Each step can
be re-run alone (`prereqs`, `containerd`, `kube`, `buildkit`, `init`, `addons`).

What it sets up, and why:

| Piece | Setting | Why |
|---|---|---|
| containerd + runc | from GitHub releases, `SystemdCgroup = true` | Kubernetes 1.36 needs containerd 2.x; Ubuntu's apt has 1.7 |
| kubeadm/kubelet/kubectl | pkgs.k8s.io, held at `KUBEADM_K8S_VERSION` | no surprise upgrades |
| BuildKit | containerd worker, namespace `k8s.io`, socket group `cg-build` | `make image-*` without Docker or a registry |
| kubeadm init | `infra/vps/kubeadm-config.yaml.tmpl`, no control-plane taint | one node runs everything (`LAYOUT=single`) |
| kube-proxy | `nodePortAddresses: 127.0.0.1/32` | NodePorts only for SSH tunnels, never on the public IP (ufw does not see them) |
| sshd | keys only, no root, `AllowGroups cg`; r2-r5 `PermitOpen` UI ports only | tunnels reach Grafana/Airflow/MLflow/MinIO/API, not Kafka or the databases |
| API audit log | `infra/vps/audit-policy.yaml` → `/var/log/kubernetes/audit/` | who changed what |
| flannel, local-path | default StorageClass `local-path` | PVCs of Kafka, MinIO, Postgres, Mongo |

## 3. Team accounts (root)

```bash
cd /opt/cryptoguard
for u in r2 r3 r4 r5; do infra/vps/users.sh add $u /root/keys/$u.pub; done   # keys sent by each member
infra/vps/users.sh rbac              # infra/k8s/rbac/team.yaml (creates the cg-* namespaces first)
infra/vps/users.sh kubeconfig r1     # R1 too works with a personal certificate: the audit log shows "r1"
infra/vps/users.sh list
```

App accounts come after the platform (step 4): `infra/vps/users.sh apps r1` … `apps r5`.

## 4. Platform, images, applications (as r1)

```bash
cd /opt/cryptoguard                                   # teammates clone their own copy into ~/repo
echo 'export CLUSTER_DRIVER=kubeadm' >> ~/.bashrc && export CLUSTER_DRIVER=kubeadm
make dev-install PY=python3 && make doctor   # Ubuntu 24.04 ships 3.12: fine for the R1 scripts on the VPS
make up                      # secrets + Kafka/topics + MinIO + Postgres (no cluster creation: kubeadm did it)
make app-images              # BuildKit -> containerd k8s.io
make image-mlflow
make up-all && make up-mlflow
make smoke PROFILE=all
make dashboards
sudo infra/vps/users.sh apps r1   # then r2..r5: personal Grafana, Airflow, MinIO accounts
```

## 5. Open the flow

```bash
make deploy-apps APPS=realtime   # API + sinks -> Flink normalizer + detector -> collectors + archiver
make deploy-apps APPS=batch      # Iceberg DDL -> Spark streaming lakehouse + flow exporter
make apps-status
```

Then in Airflow (`http://localhost:30808` through the tunnel) unpause and trigger, in this order:
`binance_vision_daily` (set `replay_btc_usd` when replaying BTC-quoted pumps), `labels_refresh`,
`aws_eth_transfers_daily` (wallet graph → Redis/Mongo), `data_quality_daily`, then `ml_retrain_daily`
(Spark MLlib retraining; docs/integration/ml-retraining.md).

## 6. Reach the UIs from a laptop (SSH tunnel)

NodePorts listen on the VPS loopback only. Each member adds one entry to `~/.ssh/config`
(Windows: `C:\Users\<you>\.ssh\config`, a file with no extension) and keeps `ssh cg-vps` open:

```
Host cg-vps
  HostName <vps-ip>
  User r3                          # your account, r1..r5
  IdentityFile ~/.ssh/cryptoguard  # the key whose .pub you sent to R1
  ServerAliveInterval 30
  ExitOnForwardFailure yes
  LocalForward 30300 127.0.0.1:30300   # Grafana
  LocalForward 30808 127.0.0.1:30808   # Airflow
  LocalForward 30500 127.0.0.1:30500   # MLflow
  LocalForward 30901 127.0.0.1:30901   # MinIO console (login cg-r1..cg-r5)
  LocalForward 30800 127.0.0.1:30800   # API + terminal (/terminal/)
  LocalForward 18083 127.0.0.1:18083   # Flink UI: personal port 1808N (r2 18082 ... r5 18085)
```

Passwords for Grafana, Airflow and MinIO are in `~/cryptoguard-credentials.txt` on the VPS.

Flink UI: each member has a personal port 1808N (N = role number; sshd only lets r2-r5 tunnel to their own),
so two people can open one at the same time. Example for r3:

```bash
kubectl -n cg-stream port-forward svc/cg-detector-rest 18083:8081       # on the VPS, keep it running
# the LocalForward 1808N line in ~/.ssh/config opens the tunnel; then http://localhost:18083 on the laptop
```

## 7. Check every hop

| Hop | Check |
|---|---|
| exchanges → raw | `kubectl -n cg-ingest logs deploy/collector-binance --tail=5`; Grafana *CG Kafka* rate of `raw.trades.*` |
| raw → canonical | rate of `canonical.trades.v1` ≈ sum of raw; `dlq.normalizer.v1` near 0 |
| canonical → features/alerts | `features.symbol_1m.v1` grows once a minute per symbol and exchange |
| alerts → Mongo → API | `curl -s localhost:30800/health`, `curl -s 'localhost:30800/alerts?limit=5'`, terminal /terminal/ |
| Kafka → Bronze | MinIO console: `cg-lake/bronze/kafka/canonical.trades.v1/dt=<today>/` |
| Bronze → Silver/Gold | Grafana *CG flows* (Iceberg rows), or Trino `select count(*) from iceberg.silver.trades` |
| wallet graph → serving | `curl -s localhost:30800/wallets/<address>/risk` |
| logs of any pod | Grafana → Explore → Loki: `{namespace="cg-stream"}` |

A quiet market produces features but few or no alerts; replay a known pump to see alerts
(`ingest/k8s/replay.job.yaml`, detector-replay is deployed suspended).

## 8. Before the demo, and when done

```bash
make backup                       # Postgres + MinIO into backups/<ts>; copy it off the VPS
```

Take a Contabo snapshot from the control panel. Cancel the plan right after ordering if you only need
one month: contracts renew automatically and need four weeks' notice. Personal certificates expire after
30 days (`users.sh kubeconfig <user>` issues a new one).
