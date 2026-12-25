"""The pump model the live detector follows, read from the MLflow registry (MLS-08/DET-11).

R4's ml_retrain_daily → compare_models registers `cg-pump-model-gold` and logs decision.json (features,
threshold, cooldown) and comparison.json (every candidate, the winner, the gate) on the run. The detector loads
`<name>@champion`; this module reads the same version so the dashboard shows what is really running.

Only the registry REST API and two small JSON artifacts are read (no model download, no inference), with a
short cache so a dashboard refresh does not hit MLflow every time.
"""

from __future__ import annotations

import json
import time
import urllib.parse
import urllib.request
from collections.abc import Callable
from typing import Any

CACHE_SECONDS = 60
TIMEOUT_SECONDS = 4

Fetch = Callable[..., bytes]  # fetch(url) for GET, fetch(url, body) for a JSON POST


def _http(url: str, body: dict | None = None) -> bytes:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:  # noqa: S310  config URL
        return response.read()


def pump_model(tracking_uri: str, name: str, alias: str, fetch: Fetch = _http) -> dict[str, Any]:
    """Version, aliases, decision and comparison of `name@alias`. Raises on a registry or artifact error."""
    base = tracking_uri.rstrip("/")
    q = urllib.parse.urlencode

    def api(path: str, **params) -> dict:
        return json.loads(fetch(f"{base}/api/2.0/mlflow/{path}?{q(params)}"))

    version = api("registered-models/alias", name=name, alias=alias)["model_version"]
    model = api("registered-models/get", name=name)["registered_model"]
    # The newest compare run that pointed at this version (a daily run on the same data reuses the version and
    # logs fresh live-alert counts), else the run that registered it.
    run_id = latest_run(base, name, str(version["version"]), fetch) or version.get("run_id")
    files = (
        {f["path"] for f in api("artifacts/list", run_id=run_id).get("files", [])}
        if run_id
        else set()
    )

    def artifact(path: str) -> dict | None:
        if path not in files:
            return None
        return json.loads(fetch(f"{base}/get-artifact?{q({'path': path, 'run_uuid': run_id})}"))

    return {
        "status": "ready",
        "name": name,
        "alias": alias,
        "version": str(version["version"]),
        "model_version": f"{name}/{version['version']}",
        "aliases": {a["alias"]: str(a["version"]) for a in model.get("aliases", [])},
        "run_id": run_id,
        "registered_run_id": version.get("run_id"),
        "created_ts_us": int(version.get("creation_timestamp", 0)) * 1000,
        "description": version.get("description") or "",
        "tags": {t["key"]: t["value"] for t in version.get("tags", [])},
        "decision": artifact("decision.json"),
        "comparison": artifact("comparison.json"),
    }


def latest_run(base: str, experiment: str, version: str, fetch: Fetch) -> str | None:
    """compare_models logs its runs in an experiment named like the model and tags them model_version."""
    q = urllib.parse.urlencode({"experiment_name": experiment})
    try:
        found = json.loads(fetch(f"{base}/api/2.0/mlflow/experiments/get-by-name?{q}"))
    except Exception:  # noqa: BLE001  no such experiment: use the registering run
        return None
    body = {
        "experiment_ids": [found["experiment"]["experiment_id"]],
        "filter": f"tags.model_version = '{version}' and attributes.status = 'FINISHED'",
        "order_by": ["attributes.start_time DESC"],
        "max_results": 1,
    }
    runs = json.loads(fetch(f"{base}/api/2.0/mlflow/runs/search", body)).get("runs", [])
    return runs[0]["info"]["run_id"] if runs else None


class CachedPumpModel:
    """pump_model() behind a time-based cache; an error is cached too, briefly, and reported, never raised."""

    def __init__(
        self, loader: Callable[[str, str], dict], ttl_s: float = CACHE_SECONDS, clock=time.monotonic
    ):
        self._loader, self._ttl, self._clock = loader, ttl_s, clock
        self._cache: dict[tuple[str, str], tuple[float, dict]] = {}

    def get(self, name: str, alias: str) -> dict:
        key, now = (name, alias), self._clock()
        hit = self._cache.get(key)
        if hit and now - hit[0] < self._ttl:
            return hit[1]
        try:
            doc = self._loader(name, alias)
        except Exception as exc:  # noqa: BLE001  registry down or alias missing: the page falls back to its snapshot
            doc = {
                "status": "unavailable",
                "name": name,
                "alias": alias,
                "message": f"Model registry not reachable or {name}@{alias} not found ({type(exc).__name__}).",
            }
        self._cache[key] = (now, doc)
        return doc
