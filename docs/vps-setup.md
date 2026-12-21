# Run the whole flow: one Linux VPS (or a WSL2 machine)

The same kind tooling as `docs/local-setup.md`, on one rented Linux VPS (ADR-0012). Use it when a laptop
cannot hold the full flow (it needs ~30-34 GB RAM with every component on).

| | Minimum | Recommended (one week of data) |
|---|---|---|
| Plan (Contabo) | Cloud VPS 8: 8 vCPU, 24 GB, NVMe (run realtime and batch one after the other) | **Cloud VPS 12: 12 vCPU, 48 GB, 200 GB NVMe** |
| Region | EU | EU (Germany). **Not US**: Binance.com refuses US IP addresses |
| OS | Ubuntu 24.04 | Ubuntu 24.04 |

One week of BTC/ETH on 4 exchanges is ~80 GB on disk (Kafka ~12, Bronze ~7, Iceberg ~6, history ~4,
Mongo/checkpoints/Prometheus ~8, images ~30, OS ~15).

## 0. Before anything else: check the flow offline

On any machine with the dev venv (`make dev-install`):

```bash
make e2e-offline
```

It runs captured exchange frames through collectors → normalizer → Bronze/Silver parser → detector →
sink (mongomock) → API and fails if any hand-off between roles breaks. No cluster needed.

## 1. Harden the VPS (once, as root)

```bash
adduser cg && usermod -aG sudo cg
mkdir -p /home/cg/.ssh && cp ~/.ssh/authorized_keys /home/cg/.ssh/ && chown -R cg:cg /home/cg/.ssh
sed -i 's/^#\?PasswordAuthentication.*/PasswordAuthentication no/; s/^#\?PermitRootLogin.*/PermitRootLogin no/' /etc/ssh/sshd_config
systemctl restart ssh
apt update && apt -y upgrade && apt -y install ufw fail2ban unattended-upgrades git make curl jq python3.11 python3.11-venv
ufw default deny incoming && ufw allow OpenSSH && ufw enable
fallocate -l 8G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile && echo '/swapfile none swap sw 0 0' >> /etc/fstab
sysctl -w fs.inotify.max_user_instances=512 fs.inotify.max_user_watches=524288
curl -s https://api.binance.com/api/v3/ping    # must print {} (HTTP 451 = region blocked)
```

**ufw does not protect ports that Docker publishes.** That is why `infra/local/kind-config*.yaml` bind
every NodePort to `127.0.0.1`. `make doctor` fails if one of them listens on a public address.

Team access: install Tailscale on the VPS and on each laptop (`tailscale up`), or use an SSH tunnel:

```bash
ssh -N -L 30800:127.0.0.1:30800 -L 30300:127.0.0.1:30300 -L 30808:127.0.0.1:30808 -L 30901:127.0.0.1:30901 cg@<vps>
# dashboard http://localhost:30800/ui · Grafana :30300 · Airflow :30808 · MinIO console :30901
```

## 2. Tools (as user `cg`)

Install Docker Engine (docs.docker.com/engine/install/ubuntu), then `sudo usermod -aG docker cg` and
log in again. Install kind, kubectl and helm at the versions in `infra/versions.env` (same commands as
`docs/local-setup.md` §3).

```bash
git clone https://github.com/nguyengiavinh16/20261_Group2_BigDataStorage-Processing.git cryptoguard
cd cryptoguard && make dev-install && make doctor
```

## 3. Platform, then images, then applications

The order matters: Airflow is only installed when its image exists, and images are loaded into kind
only when the cluster exists.

```bash
make up                      # kind + secrets + Kafka/topics + MinIO + Postgres
make app-images              # ingest streaming detector serving batch airflow -> loaded into kind
make image-mlflow            # optional
make up-all                  # + Flink op, Spark op, Airflow, Mongo, Redis, Prometheus/Grafana
make smoke PROFILE=all
make dashboards              # R1 + R4 + R5 dashboards into Grafana
```

## 4. Open the flow

```bash
make deploy-apps APPS=realtime   # API + sinks -> Flink normalizer + detector -> collectors + archiver
make deploy-apps APPS=batch      # Iceberg DDL -> Spark streaming lakehouse + flow exporter
make apps-status
```

Then in Airflow (http://localhost:30808) unpause and trigger, in this order:
`binance_vision_daily` (set `replay_btc_usd` when replaying BTC-quoted pumps), `labels_refresh`,
`aws_eth_transfers_daily` (wallet graph → Redis/Mongo), `data_quality_daily`, then `ml_retrain_daily`
(Spark MLlib retraining, needs `make up-mlflow`; docs/integration/ml-retraining.md).

## 5. Check every hop

| Hop | Check |
|---|---|
| exchanges → raw | `kubectl -n cg-ingest logs deploy/cg-collector-binance --tail=5`; Grafana *CG Kafka* rate of `raw.trades.*` |
| raw → canonical | rate of `canonical.trades.v1` ≈ sum of raw; `dlq.normalizer.v1` near 0 |
| canonical → features/alerts | `features.symbol_1m.v1` grows once a minute per symbol and exchange |
| alerts → Mongo → API | `curl -s localhost:30800/health`, `curl -s 'localhost:30800/alerts?limit=5'`, dashboard /ui |
| Kafka → Bronze | MinIO console: `cg-lake/bronze/kafka/canonical.trades.v1/dt=<today>/` |
| Bronze → Silver/Gold | Grafana *CG flows* (Iceberg rows), or Trino `select count(*) from iceberg.silver.trades` |
| wallet graph → serving | `curl -s localhost:30800/wallets/<address>/risk` |

A quiet market produces features but few or no alerts; replay a known pump to see alerts
(`ingest/k8s/replay.job.yaml`, detector-replay is deployed suspended).

## 6. Before the demo, and when done

```bash
make backup                       # Postgres + MinIO into backups/<ts>; copy it off the VPS
```

Take a Contabo snapshot from the control panel. Cancel the plan right after ordering if you only need
one month: contracts renew automatically and need four weeks' notice.
