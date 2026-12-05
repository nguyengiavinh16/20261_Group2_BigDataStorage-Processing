"""Validate and optionally register Avro schemas from libs/common/.../avro/."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from cryptoguard_common.log import get_logger
from cryptoguard_common.paths import repo_root

log = get_logger("scripts.register_schemas")
AVRO_DIR = repo_root() / "libs" / "common" / "src" / "cryptoguard_common" / "avro"


def load_and_validate_avsc_files(avro_dir: Path = AVRO_DIR) -> list[tuple[str, str, dict[str, Any]]]:
    results: list[tuple[str, str, dict[str, Any]]] = []
    for path in sorted(avro_dir.glob("*.avsc")):
        obj = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(obj, dict) or obj.get("type") != "record" or not obj.get("fields"):
            raise ValueError(f"Invalid Avro schema: {path}")
        results.append((path.name, f"{path.stem}-value", obj))
    return results


def register_all(registry_url: str, dry_run: bool = False) -> list[dict[str, Any]]:
    import requests

    outcomes = []
    for filename, subject, obj in load_and_validate_avsc_files():
        if dry_run:
            log.info("[DRY-RUN] valid Avro schema %s -> %s", filename, subject)
            outcomes.append({"file": filename, "subject": subject, "status": "validated"})
            continue
        resp = requests.post(
            f"{registry_url.rstrip('/')}/subjects/{subject}/versions",
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
            json={"schema": json.dumps(obj)},
            timeout=10,
        )
        resp.raise_for_status()
        outcomes.append({"file": filename, "subject": subject, "status": "registered", "id": resp.json().get("id")})
    return outcomes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--registry-url", default="http://localhost:8085")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    register_all(args.registry_url, dry_run=args.dry_run)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
