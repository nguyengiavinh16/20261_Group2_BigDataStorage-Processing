"""Component defaults layered under the shared config/environment loader."""

from pathlib import Path

import yaml

from cryptoguard_common.config import load_config


def configuration() -> dict:
    cfg = load_config()
    path = Path(__file__).resolve().parents[3] / "config/retraining.local.yaml"
    defaults = yaml.safe_load(path.read_text())
    cfg["retraining"] = {**defaults, **cfg.get("retraining", {})}
    options = cfg["retraining"]
    if options["min_test_events"] < 5 or options["min_event_days"] < 3:
        raise ValueError("retraining must preserve the protocol's >= 3 days and >= 5 test events")
    if not 0 < options["heartbeat_seconds"] < options["lease_seconds"]:
        raise ValueError("heartbeat_seconds must be positive and less than lease_seconds")
    for name in (
        "min_usd_fraction",
        "min_baseline_fraction",
        "min_complete_fraction",
        "min_recall",
        "min_precision",
    ):
        if not 0 <= options[name] <= 1:
            raise ValueError(f"{name} must be in [0,1]")
    for name in ("max_file_bytes", "max_rows", "min_rows", "threads"):
        if options[name] <= 0:
            raise ValueError(f"{name} must be positive")
    return cfg
