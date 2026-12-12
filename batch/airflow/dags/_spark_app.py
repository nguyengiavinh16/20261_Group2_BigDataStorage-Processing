"""Shared helper to build and submit SparkApplication manifests for Kubernetes."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml

TEMPLATE_PATH = Path(__file__).resolve().parents[2] / "k8s" / "sparkapplication.template.yaml"
SPARK_GROUP = "sparkoperator.k8s.io"
SPARK_VERSION = "v1beta2"
SPARK_PLURAL = "sparkapplications"


def build_spark_application_spec(
    name: str,
    main_module_path: str,
    arguments: list[str],
    *,
    profile: str = "local",
) -> dict[str, Any]:
    """Load batch/k8s/sparkapplication.template.yaml and customize name, script, and arguments."""
    spec = yaml.safe_load(TEMPLATE_PATH.read_text(encoding="utf-8"))
    spec["metadata"]["name"] = name
    spec["spec"]["mainApplicationFile"] = main_module_path
    spec["spec"]["arguments"] = arguments
    for env_entry in spec["spec"]["driver"].get("env", []):
        if env_entry.get("name") == "CG_PROFILE":
            env_entry["value"] = profile
    for env_entry in spec["spec"]["executor"].get("env", []):
        if env_entry.get("name") == "CG_PROFILE":
            env_entry["value"] = profile
    return spec


def submit_spark_application(
    spec: dict[str, Any],
    *,
    namespace: str | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Submit a SparkApplication CRD to Kubernetes via Spark Operator (idempotent on 409)."""
    ns = namespace or spec.get("metadata", {}).get("namespace", "cg-batch")
    name = spec["metadata"]["name"]

    if dry_run or os.environ.get("CG_AIRFLOW_DRY_RUN", "").strip().lower() in ("1", "true", "yes"):
        return {"submitted": False, "mode": "dry_run", "name": name, "namespace": ns, "manifest": spec}

    try:
        from kubernetes import client, config
        from kubernetes.client.rest import ApiException
    except ImportError:
        return {"submitted": False, "mode": "no_k8s_client", "name": name, "namespace": ns, "manifest": spec}

    try:
        config.load_incluster_config()
    except Exception:  # noqa: BLE001
        try:
            config.load_kube_config()
        except Exception:  # noqa: BLE001
            return {"submitted": False, "mode": "no_cluster", "name": name, "namespace": ns, "manifest": spec}

    api = client.CustomObjectsApi()
    try:
        api.create_namespaced_custom_object(
            group=SPARK_GROUP,
            version=SPARK_VERSION,
            namespace=ns,
            plural=SPARK_PLURAL,
            body=spec,
        )
    except ApiException as exc:
        if exc.status != 409:
            raise
        api.delete_namespaced_custom_object(
            group=SPARK_GROUP,
            version=SPARK_VERSION,
            namespace=ns,
            plural=SPARK_PLURAL,
            name=name,
        )
        api.create_namespaced_custom_object(
            group=SPARK_GROUP,
            version=SPARK_VERSION,
            namespace=ns,
            plural=SPARK_PLURAL,
            body=spec,
        )
    return {"submitted": True, "mode": "kubernetes", "name": name, "namespace": ns, "manifest": spec}
