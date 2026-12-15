# Setup on your own machine (WSL2 + kind), for every team member

The whole platform runs on the team members' Windows machines inside **WSL2 Ubuntu**. There is no cloud (ADR-0007).
WSL2 is a lightweight Hyper-V virtual machine; Docker and the kind Kubernetes nodes run inside it.

Target: 16 GB RAM laptop (daily work, `LAYOUT=single`); one demo machine with 32 GB (`LAYOUT=ha`); 60 GB free on C:.

## 1. WSL2 (Windows side, PowerShell as admin, once)

```powershell
wsl --install -d Ubuntu-24.04        # reboot if asked, create your Linux user
wsl --set-default-version 2
wsl -l -v                            # Ubuntu-24.04 must show VERSION 2
```

Give the VM enough memory: copy [infra/local/wslconfig.example](../infra/local/wslconfig.example) to
`C:\Users\<you>\.wslconfig`, adjust `memory=` (16 GB laptop: `10GB`-`12GB`; demo machine for `LAYOUT=ha`: `24GB`+), then:

```powershell
wsl --shutdown                       # the new limits apply at the next start
```

Without `.wslconfig` WSL2 only gets about half of the RAM, which is too little for Kafka + Flink + Spark together.

## 2. Docker (pick ONE)

| Option | When | Setup |
|---|---|---|
| **A. Docker Desktop** (WSL2 backend) | simplest, GUI | Install Docker Desktop → Settings → Resources → WSL integration → enable for Ubuntu-24.04. Its memory is the WSL2 VM memory (`.wslconfig`) |
| **B. Docker Engine inside Ubuntu** | no Docker Desktop licence / lighter | enable systemd ([infra/local/wsl.conf.example](../infra/local/wsl.conf.example) → `/etc/wsl.conf`, `wsl --shutdown`), then in Ubuntu: `curl -fsSL https://get.docker.com \| sh && sudo usermod -aG docker $USER` and re-open the shell |

## 3. Tools (inside Ubuntu)

| Tool | Version | Check |
|---|---|---|
| kind | pinned in `infra/versions.env` (v0.33.0) | `kind version` |
| kubectl | ≥ 1.35 | `kubectl version --client` |
| helm | 3.x | `helm version` |
| Python 3.11 + venv | 3.11 | `python3.11 --version` (`sudo apt install python3.11 python3.11-venv`, or deadsnakes PPA / uv) |
| make, git, curl | any | |
| Java 17 (R2, R3, R4) | 17 | `java -version` (`sudo apt install openjdk-17-jdk`) |

kind binary: `curl -Lo kind https://kind.sigs.k8s.io/dl/v0.33.0/kind-linux-amd64 && chmod +x kind && sudo mv kind /usr/local/bin/`.

Kernel limit used by kind (Ubuntu, once):

```bash
echo 'fs.inotify.max_user_instances=1024' | sudo tee /etc/sysctl.d/99-kind.conf && sudo sysctl --system
```

## 4. First run

**Clone inside the Linux filesystem** (`~/code/...`), not under `/mnt/c/...` (5-10x slower, and file watching breaks).

```bash
mkdir -p ~/code && cd ~/code && git clone <repo-url> cryptoguard && cd cryptoguard
make doctor               # WSL memory, .wslconfig, systemd, Docker, tools, ports, inotify: fix every FAIL
make dev-install && make test
make up                   # kind + secrets (.env created and filled) + Kafka + 14 topics + Postgres + MinIO
make smoke                # all checks must PASS
```

Open dashboards from the **Windows browser**: `http://localhost:30300` (Grafana), `:30500` (MLflow), `:30808`
(Airflow), `:30901` (MinIO console). WSL2 forwards localhost ports to Windows.

Then only the profiles your role needs:

| Role | Profiles |
|---|---|
| R1 | everything, one at a time on 16 GB; `make up-monitoring` |
| R2 | `make up-stream` (+ `up-serving` only for end-to-end tests) |
| R3 | `make up-stream up-serving` |
| R4 | `make up-batch` (Airflow: `make image-airflow` first) |
| R5 | `make up-serving`, `make image-mlflow up-mlflow` |

Each profile has its own check: `make smoke PROFILE=stream|batch|serving|mlflow|monitoring`.

## 5. Demo machine: `LAYOUT=ha`

```bash
make down                                  # a single-node cluster cannot be converted
make up LAYOUT=ha && make smoke LAYOUT=ha  # 1 control plane + 3 workers, Kafka 3 brokers (RF 3, min ISR 2)
make up-stream up-serving up-monitoring LAYOUT=ha
make chaos-kafka-broker                    # writes continue while one broker is down
```

All kind nodes share the same physical machine: this demonstrates pod/node/process failures, not hardware loss.

## 6. Keep your data

Everything is inside the WSL2 virtual disk. Before `make down`, `wsl --unregister` or experiments:
`make backup` → `backups/<timestamp>/` (Postgres dump + MinIO data). Copy it to Windows, for example
`cp -r backups/<ts> /mnt/c/Users/<you>/cryptoguard-backups/`. Restore into a fresh cluster with
`make up && make restore BACKUP=backups/<ts>`.

## 7. Troubleshooting

| Symptom | Fix |
|---|---|
| `make doctor`: WSL memory FAIL/WARN | create/raise `memory=` in `C:\Users\<you>\.wslconfig`, then `wsl --shutdown` |
| Port already in use | another program uses it (often an old docker-compose Kafka/Mongo): stop it |
| Kafka client hangs | use `localhost:32100`; the broker advertises `localhost:32000` (`ha`: 32000-32002), all mapped by kind |
| Pods `Pending` | not enough memory: stop other profiles or raise `.wslconfig` memory |
| `CreateContainerConfigError` | a Secret is missing: `make secrets` |
| `ImagePullBackOff` on `cg-*` images | build + load: `make image-<component>` |
| `too many open files` / pods restarting | inotify limit (§3) |
| Everything stopped after Windows sleep/reboot | `docker start $(docker ps -aq --filter name=cryptoguard)`; pods recover by themselves |
| Windows C: filling up | the WSL disk grows: `docker system prune -a`, delete old images; `sparseVhd=true` in `.wslconfig` |
| Changed `CG_POSTGRES__PASSWORD` after the first start | Postgres keeps the old one: `make backup`, `make down up`, `make restore` (or `ALTER USER`) |
| Cluster created with the old skeleton (Strimzi `v1beta2`) | `make down && make up` once (Strimzi is now installed with Helm) |
