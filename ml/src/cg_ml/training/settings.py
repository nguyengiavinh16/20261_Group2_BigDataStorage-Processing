"""Training options from component YAML plus shared profile/environment configuration."""

from pathlib import Path

import yaml

from cryptoguard_common.config import load_config


def load_training_config() -> dict:
    defaults = yaml.safe_load(
        (Path(__file__).resolve().parents[3] / "config/training.yaml").read_text()
    )
    return {**defaults, **load_config().get("training", {})}
