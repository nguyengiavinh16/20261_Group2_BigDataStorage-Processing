# ADR-0012: Host the kind cluster on one rented Linux VPS for the full-flow runs
- Status: Proposed
- Date: 2026-12-21
- Deciders: R1 (platform), team to confirm
- Supersedes: the "personal machines only" hosting part of ADR-0007. Everything else in ADR-0007 stays:
  no managed cloud services, no Terraform, kind + the same scripts.

## Context
The full flow (Kafka, three Flink jobs, Spark streaming + batch, Airflow, MinIO, Postgres, Mongo, Redis,
Prometheus/Grafana) needs ~30-34 GB RAM and ~80 GB disk for one week of BTC/ETH data on four exchanges.
Team laptops have 16 GB. R3 could only run the replay on a Flink MiniCluster for that reason.

## Decision
Rent one Linux VPS (Contabo Cloud VPS 12: 12 vCPU, 48 GB, 200 GB NVMe, EU region, one-month term) and
run the unchanged kind tooling on it (`docs/vps-setup.md`). Laptops keep `LAYOUT=single` for development;
`make e2e-offline` checks the role hand-offs without any cluster.

- Every kind NodePort binds to `127.0.0.1` (Docker bypasses ufw). Team access through Tailscale or SSH
  tunnels; nothing is published on the public address.
- Region EU: Binance.com rejects US addresses.
- Data stays within `config/local.yaml` budgets; `make backup` before the demo and before cancelling.

## Consequences
- Good: the whole flow runs at once; no change to manifests or scripts beyond the localhost binding; the
  same commands work on WSL2.
- Bad: one machine is a single point of failure (snapshots + `make backup`); shared vCPUs may slow Flink
  checkpoints (upgrade to a dedicated-core VDS if checkpoints time out); ~€27 for the month.
- Follow-up: the team confirms this ADR; secrets are created on the VPS with `make secrets` and never
  copied from laptops.
