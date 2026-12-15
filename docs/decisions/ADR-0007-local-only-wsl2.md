# ADR-0007: Run everything on the team's own machines (WSL2 + kind), no cloud

- Status: Accepted (supersedes the cloud parts of ADR-0001 and ADR-0002)
- Date: 2026-11-30
- Deciders: whole team

## Context
ADR-0001 planned local development on kind and a move to GCP VMs (kubeadm, GCS) in phase P4. The team decided not
to use any cloud: no billing account and credit risk, no shared state outside the members' machines, and the course
requirement "Kubernetes on virtual machines" is met locally because WSL2 itself is a lightweight Hyper-V virtual machine
in which the Kubernetes nodes (kind) run.

## Decision
- Every member runs the platform inside **WSL2 Ubuntu** with Docker (Desktop WSL2 backend or Engine in the distro)
  and **kind**. Resources are set per machine in `%USERPROFILE%\.wslconfig` (`infra/local/wslconfig.example`).
- Two cluster layouts, same manifests and scripts (`make up LAYOUT=...`):
  - `single` (default): 1 kind node, Kafka 1 broker, RF 1. Every laptop (16 GB).
  - `ha`: 1 control plane + 3 workers, Kafka 3 brokers spread by anti-affinity, RF 3, min ISR 2. One demo machine
    (≥ 24 GB for WSL2) for scheduling, scale-out and fault-tolerance demos.
- Object storage stays **MinIO** (S3 API) for good; GCS, Terraform, kubeadm, Calico/Longhorn and all `infra/cloud/`
  code are removed. `config/cloud.yaml` is unused (owned jointly; delete in a team PR).
- Data lives on one machine, so **backups** become a platform feature: `make backup` / `make restore`.
- Data volume is bounded by the machine: `data_budget` in `config/local.yaml` for laptops; the demo machine may raise it.

## Consequences
- + Zero cloud cost, nothing to stop at night, no credentials outside the team, simpler platform (one target).
- + The `ha` layout keeps a real multi-node story (3 workers, RF 3) for the report.
- − All kind nodes share one physical host: `ha` proves pod/node/process failures, not hardware failures. Say it.
- − Scale is limited by RAM/disk of the biggest machine; the report states the measured limits (O8) honestly.
- − Each member's data is separate; shared datasets are re-downloaded from public sources or passed as backups.

## Alternatives considered
- GCP (ADR-0001 plan): rejected by the team (cost/credit risk).
- k3s/kubeadm on several team laptops on one LAN: real multi-machine cluster, but fragile networking (Wi-Fi, NAT,
  sleeping laptops) for a demo; possible later experiment, not the baseline.
- Docker Compose: does not satisfy the Kubernetes requirement.
