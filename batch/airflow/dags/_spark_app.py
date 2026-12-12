"""Shared helper to build SparkApplication manifests for Kubernetes from sparkapplication.template.yaml."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

TEMPLATE_PATH = Path(__file__).resolve().parents[2] / "k8s" / "sparkapplication.template.yaml"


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
