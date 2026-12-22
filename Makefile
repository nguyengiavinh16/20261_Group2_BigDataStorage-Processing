# CryptoGuard developer entry points. Run from the WSL2 Ubuntu shell (ADR-0007: no cloud) or on the VPS.
# CLUSTER_DRIVER=kind (default, laptops) | kubeadm (the VPS: kubeadm + containerd, no Docker, ADR-0012)
SHELL := /bin/bash
PY ?= python3.11
VENV ?= .venv
ACT := source $(VENV)/bin/activate
CLUSTER ?= cryptoguard
CLUSTER_DRIVER ?= kind
export CLUSTER_DRIVER

.PHONY: help dev-install lint fmt test contracts gen-topics check-generated validate \
        doctor secrets up up-stream up-batch up-serving up-mlflow up-monitoring up-trino up-all \
        smoke dashboards chaos-% status down backup restore image-% seed-samples protect-main \
        e2e-offline app-images deploy-apps apps-status apps-down test-mllib

help:
	@grep -E '^[a-zA-Z_%-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-18s %s\n",$$1,$$2}'

# ---------- Python ----------
dev-install: ## Create venv and install libs/common + dev tools
	$(PY) -m venv $(VENV)
	$(ACT) && pip install -U pip && pip install -r requirements-dev.txt

lint: ## ruff check
	$(ACT) && ruff check . && ruff format --check .

fmt: ## ruff format + autofix
	$(ACT) && ruff format . && ruff check --fix .

test: contracts ## Unit tests for all components (no cluster needed)
	$(ACT) && pytest -q

contracts: ## Validate contracts/samples against contracts/schemas
	$(ACT) && pytest -q contracts/tests

gen-topics: ## Generate Strimzi KafkaTopic CRs from contracts/kafka-topics.yaml (single + ha layouts)
	$(ACT) && python infra/scripts/gen_topics.py --layout single --out infra/k8s/generated/topics.local.yaml
	$(ACT) && python infra/scripts/gen_topics.py --layout ha --out infra/k8s/generated/topics.ha.yaml

check-generated: gen-topics ## Fail if generated files are stale (used by CI)
	$(ACT) && python infra/grafana/build_dashboards.py
	git diff --exit-code infra/k8s/generated/ infra/grafana/dashboards/

validate: ## Static checks of all K8s manifests (labels, images, resources, CRD schemas of pinned operators)
	$(ACT) && python infra/scripts/validate_manifests.py

test-mllib: ## Spark MLlib job tests in the Spark image (docker; on the VPS this runs in CI job `mllib`)
	@[ "$(CLUSTER_DRIVER)" = kind ] || { echo "no Docker on the VPS: the CI job 'mllib' runs these tests"; exit 1; }
	source infra/versions.env && docker run --rm -v "$(CURDIR)":/repo -w /repo -e HOME=/tmp "$$SPARK_IMAGE" bash -c \
	  'pip3 install -q --user pytest pyyaml jsonschema pandas pyarrow && PY4J=$$(ls /opt/spark/python/lib/py4j-*.zip) && \
	   PYTHONPATH=/opt/spark/python:$$PY4J:libs/common/src:ingest/src:batch/src:ml/src \
	   python3 -m pytest -q -p no:cacheprovider ml/tests/test_train_mllib_spark.py ml/tests/test_mllib_spec.py ingest/tests/test_inject.py'

e2e-offline: ## Whole flow without a cluster: captured frames -> collectors -> normalizer -> bronze -> detector -> sink -> API
	$(ACT) && python infra/scripts/e2e_offline.py

# ---------- Cluster: kind inside WSL2 (laptops) or kubeadm (VPS), no cloud: ADR-0007, ADR-0012 ----------
# LAYOUT=single (default, every laptop) | LAYOUT=ha (1 control plane + 3 workers, Kafka 3 brokers, demo machine)
LAYOUT ?= single
export LAYOUT

doctor: ## Preflight check (laptop: WSL2, Docker, ports | CLUSTER_DRIVER=kubeadm: VPS node, BuildKit, NodePorts)
	bash infra/scripts/doctor.sh

secrets: ## Create/refresh all K8s Secrets from .env (generates missing service-user keys)
	bash infra/scripts/create-secrets.sh

up: ## cluster + core (secrets, Kafka, topics, MinIO + users, Postgres). LAYOUT=ha for 3 workers
	bash infra/scripts/up-local.sh core

up-stream: ## + Flink Kubernetes Operator
	bash infra/scripts/up-local.sh stream

up-batch: ## + Spark Operator + Airflow
	bash infra/scripts/up-local.sh batch

up-serving: ## + MongoDB + Redis
	bash infra/scripts/up-local.sh serving

up-mlflow: ## + MLflow server (run make image-mlflow first)
	bash infra/scripts/up-local.sh mlflow

up-monitoring: ## + Prometheus, Grafana, PodMonitors, CryptoGuard dashboards
	bash infra/scripts/up-local.sh monitoring

up-trino: ## + Trino on the Iceberg catalog (optional)
	bash infra/scripts/up-local.sh trino

up-all: ## core + stream + batch + serving + monitoring (needs >= 12 GB in WSL2)
	bash infra/scripts/up-local.sh all

PROFILE ?= core
smoke: ## Acceptance checks: make smoke PROFILE=core|stream|batch|serving|mlflow|monitoring|all [LAYOUT=ha]
	bash infra/scripts/smoke-test.sh $(PROFILE)

dashboards: ## Regenerate Grafana dashboards and load them into the cluster
	$(ACT) && python infra/grafana/build_dashboards.py
	bash infra/scripts/load-dashboards.sh

chaos-%: ## Fault injection demo: make chaos-kafka-broker | chaos-flink-tm | chaos-collector | chaos-minio
	bash infra/scripts/chaos.sh $*

status: ## Pods across cg-* namespaces
	kubectl get pods -A -l 'app.kubernetes.io/part-of=cryptoguard' -o wide || true
	kubectl get pods -A | grep -E '^cg-' || true

down: ## Delete the kind cluster (data in PVCs is lost: make backup first). VPS: see the message
	@if [ "$(CLUSTER_DRIVER)" = kubeadm ]; then \
	  echo "kubeadm: 'make apps-down' stops the apps; deleting the cluster is 'sudo CONFIRM=yes infra/vps/bootstrap-node.sh reset'"; \
	else kind delete cluster --name $(CLUSTER); fi

backup: ## Dump Postgres + MinIO data into backups/<timestamp>/ (copy it off the WSL disk)
	bash infra/scripts/backup.sh backup

restore: ## Restore into a fresh cluster: make restore BACKUP=backups/<timestamp>
	bash infra/scripts/backup.sh restore $(BACKUP)

# ---------- Applications (R2-R5) on top of up-all ----------
APPS ?= all
app-images: ## Build every app image and make it available to the cluster (ingest streaming detector serving batch mltrain airflow)
	bash infra/scripts/deploy-apps.sh images

deploy-apps: ## Deploy the app flows in order: make deploy-apps APPS=realtime|batch|all
	bash infra/scripts/deploy-apps.sh $(APPS)

apps-status: ## App pods, FlinkDeployments, SparkApplications
	bash infra/scripts/deploy-apps.sh status

apps-down: ## Remove the apps (keeps Kafka/MinIO/Mongo data)
	bash infra/scripts/deploy-apps.sh down

# ---------- Images ----------
# Usage: make image-ingest | image-streaming | image-detector | image-batch | image-airflow | image-serving | image-mlflow
image-%: ## Build a component image (kind: docker + kind load | kubeadm: BuildKit into containerd)
	bash infra/scripts/build-image.sh $*

seed-samples: ## Publish contracts/samples/*.jsonl into their Kafka topics (local)
	$(ACT) && python infra/scripts/seed_samples.py

protect-main: ## INF-01: branch protection on main (needs gh CLI as repo admin)
	bash infra/scripts/github-protect-main.sh
