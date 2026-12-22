"""Render the model dashboard ConfigMap; apply explicitly with kubectl (see ml/docs/R5_COMMANDS.md)."""

import json

from build_model_dashboard import build_dashboard

from cg_serving.settings import settings
from cryptoguard_common.config import load_config


def main() -> None:
    document = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {
            "name": "cg-r5-model-dashboard",
            "namespace": settings()["grafana_namespace"],
            "labels": {"grafana_dashboard": "1", "app.kubernetes.io/part-of": "cryptoguard"},
            "annotations": {"grafana_folder": "CryptoGuard/Models"},
        },
        "data": {
            "cryptoguard-models.json": json.dumps(
                build_dashboard(load_config()), ensure_ascii=False
            )
        },
    }
    print(json.dumps(document, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
