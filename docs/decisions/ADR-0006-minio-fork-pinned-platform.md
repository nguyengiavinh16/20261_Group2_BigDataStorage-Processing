# ADR-0006: MinIO community fork, pinned platform versions, CRD-validated manifests

- Status: Accepted
- Date: 2026-11-30
- Deciders: R1 (impact: everyone)

## Context
Checking the platform against the registries on 2026-11-30 showed that the skeleton would not start:
1. `minio/minio` and `minio/mc` no longer exist on Docker Hub (MinIO ended its community binary/image distribution in 2025).
2. Strimzi 1.x serves only the `kafka.strimzi.io/v1` API; our manifests used `v1beta2`.
3. `https://strimzi.io/install/latest` and `downloads.apache.org` (latest Flink operator only) make installs non-reproducible.

## Decision
- Object storage locally: **`pgsty/minio`** (community-maintained fork of MinIO, same S3 API and `mc` admin CLI,
  ~6 M pulls) pinned by release tag; client `pgsty/mc`. Service name stays `cg-minio` so no consumer changes.
- One file, **`infra/versions.env`**, pins every platform version (kind node digest, charts, images). Scripts and CI read it.
- Operators are installed with **Helm at pinned chart versions** (Strimzi OCI chart, Flink operator from archive.apache.org).
- All manifests use the API versions served by the pinned CRDs; **`make validate` / CI** validate every Custom Resource
  against those exact CRD schemas (R08), so a future bump that removes an API fails in CI, not on someone's laptop.

## Consequences
- + Reproducible clusters on the 5 WSL2 machines; drift is visible in one diff.
- + Least-privilege MinIO users are possible (`mc admin policy`), one per role.
- − Dependence on a community fork (MinIO is the only lake since ADR-0007). Fallback: any S3-compatible server
  (SeaweedFS, Garage) behind the same `cg-minio` Service; only the init Job changes.
- − Version bumps need a PR that updates `versions.env`, re-runs `make validate` and `make smoke`.

## Alternatives considered
- Older `minio/minio` tags from a mirror: unmaintained, unknown provenance.
- SeaweedFS/Garage now: different admin model, R3 already relies on MinIO-style per-prefix policies.
