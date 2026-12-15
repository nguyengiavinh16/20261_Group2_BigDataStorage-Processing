"""Serving defaults + shared profile/environment configuration."""

from pathlib import Path

import yaml

from cryptoguard_common.config import load_config


def settings() -> dict:
    defaults = yaml.safe_load(
        (Path(__file__).resolve().parents[2] / "config/local.yaml").read_text()
    )
    return {**defaults, **load_config().get("serving", {})}
