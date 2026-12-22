# ADR-0012: One rented Linux VPS running Kubernetes with kubeadm (no Docker) for the full flow
- Status: Proposed
- Date: 2026-12-21, revised 2026-12-22 (kind on the VPS replaced by kubeadm)
- Deciders: R1 (platform), team to confirm
- Supersedes: the "personal machines only" hosting part of ADR-0007. Everything else in ADR-0007 stays:
  no managed cloud services, no Terraform, same manifests, same `make` targets.

## Context
The full flow (Kafka, three Flink jobs, Spark streaming + batch, Airflow, MinIO, Postgres, Mongo, Redis,
Prometheus/Grafana) needs ~30-34 GB RAM and ~80 GB disk for one week of BTC/ETH data on four exchanges.
Team laptops have 16 GB. R3 could only run the replay on a Flink MiniCluster for that reason.

The course asks for the system to run on Kubernetes rather than Docker. Every workload already is a
Kubernetes object (Strimzi, FlinkDeployment, SparkApplication, Helm charts, Deployments, Jobs); only the
kind nodes (containers in Docker) and the image builds (`docker build` + `kind load`) used Docker.

Five people share the machine, so access must be personal and limited to each role's namespaces.

## Decision
Rent one Linux VPS (Contabo Cloud VPS 12: 12 vCPU, 48 GB, 200 GB NVMe, EU region, one-month term) and
install upstream Kubernetes on it with **kubeadm + containerd** (`infra/vps/bootstrap-node.sh`,
`docs/vps-setup.md`). Laptops keep kind (`CLUSTER_DRIVER=kind`, the default) for development.

- `CLUSTER_DRIVER=kubeadm` switches `up-local.sh`, `build-image.sh` and `doctor.sh` (shared code in
  `infra/scripts/lib/cluster.sh`). Manifests and `make` targets do not change.
- Images are built by **BuildKit** (containerd worker, namespace `k8s.io`) straight into the store the
  kubelet reads: no Docker daemon, no registry, `imagePullPolicy: Never` keeps working. The Dockerfiles
  stay (they are OCI build recipes).
- Kubernetes 1.36 (`KUBEADM_K8S_VERSION`), containerd 2.x, flannel CNI, local-path-provisioner as the
  default StorageClass. Versions in `infra/versions.env`.
- Network exposure: only SSH (port 22, keys only, fail2ban) is public; ufw blocks the rest. kube-proxy
  `nodePortAddresses: 127.0.0.1/32`, so the UIs are reached through SSH tunnels; sshd `PermitOpen` lets
  r2-r5 tunnel to the UI ports and the API server only, not to Kafka or the databases. No VPN (Tailscale
  was considered and dropped: one more account per person and a third-party service for little gain).
- Access per person (`infra/vps/users.sh`, `docs/vps-access.html`): Linux accounts `r1`…`r5` (sudo for
  R1 only); a kubeadm client certificate per person (30 days); RBAC in `infra/k8s/rbac/team.yaml`
  (everyone reads, each role writes its namespaces, R1 is cluster-admin); API audit log; personal
  Grafana/Airflow/MinIO accounts. Contabo panel: R1 + one backup sub-user without billing rights.
- `LAYOUT=single` on the VPS. `LAYOUT=ha` needs three worker nodes (`kubeadm join`) or kind on a laptop.
- Region EU: Binance.com rejects US addresses. Data stays within `config/local.yaml` budgets;
  `make backup` before the demo and before cancelling.

## Consequences
- Good: the system runs on standard Kubernetes without Docker; the same commands work on laptops and on
  the VPS; access is personal, least-privilege and audited; the whole flow runs at once.
- Bad: one machine is a single point of failure (snapshots + `make backup`); R1 maintains a real node
  (containerd, kubelet, certificates); shared vCPUs may slow Flink checkpoints (move to a dedicated-core
  VDS if checkpoints time out); ~€27 for the month. BuildKit access (`cg-build`) lets a member replace
  any image on the node: accepted inside a five-person team, noted for anything larger.
- `make test-mllib` needs Docker; the CI job `mllib` runs the same Spark tests with Java + pyspark.
- Follow-up: the team confirms this ADR; secrets are created on the VPS with `make secrets` and never
  copied from laptops; versions in `infra/versions.env` are checked on the release pages at first run.
