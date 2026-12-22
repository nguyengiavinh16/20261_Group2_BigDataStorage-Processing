"""Pure Kubernetes manifest builders, shared by the standalone Job and the Airflow adapter."""

import argparse
import json

from cg_ml.retraining.identity import digest, encoded
from cg_ml.retraining.settings import configuration


def pod_template(cfg, arguments):
    options = cfg["retraining"]
    return {
        "metadata": {
            "labels": {"app": "cg-retraining", "app.kubernetes.io/part-of": "cryptoguard"}
        },
        "spec": {
            "restartPolicy": "Never",
            "activeDeadlineSeconds": options["job_deadline_seconds"],
            "securityContext": {"runAsNonRoot": True, "runAsUser": 10001, "fsGroup": 10001},
            "containers": [
                {
                    "name": "base",
                    "image": options["image"],
                    "imagePullPolicy": "IfNotPresent",
                    "command": ["python", "-m", "cg_ml.retraining.pipeline"],
                    "args": arguments,
                    "envFrom": [
                        {"configMapRef": {"name": options["config_map"]}},
                        {"secretRef": {"name": options["storage_secret"]}},
                    ],
                    "resources": {
                        "requests": {
                            "cpu": options["cpu_request"],
                            "memory": options["memory_request"],
                        },
                        "limits": {"cpu": options["cpu_limit"], "memory": options["memory_limit"]},
                    },
                    "securityContext": {
                        "allowPrivilegeEscalation": False,
                        "capabilities": {"drop": ["ALL"]},
                    },
                }
            ],
        },
    }


def job_manifest(cfg, uri):
    key = digest(encoded({"snapshot": uri, "options": cfg["retraining"]}))[:20]
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": f"cg-retrain-{key}",
            "namespace": cfg["retraining"]["namespace"],
            "labels": {"app": "cg-retraining", "app.kubernetes.io/part-of": "cryptoguard"},
        },
        "spec": {
            "backoffLimit": cfg["retraining"]["airflow_retries"],
            "ttlSecondsAfterFinished": cfg["retraining"]["job_ttl_seconds"],
            "template": pod_template(cfg, ["--snapshot", uri]),
        },
    }


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Render a local retraining Job without creating resources"
    )
    parser.add_argument("--snapshot", required=True)
    args = parser.parse_args(argv)
    print(json.dumps(job_manifest(configuration(), args.snapshot), indent=2))


if __name__ == "__main__":
    main()
