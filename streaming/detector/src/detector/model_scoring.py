"""DET-11. Load a pinned R5 XGBoost model once per worker, never per record."""

import logging
import re
from dataclasses import dataclass, replace
from math import isfinite
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger, log_kv
from cryptoguard_common.timeutil import US_PER_SECOND
from detector.signals import DecisionKey, OptionalRules, Signal, model_signal

_log = get_logger("detector.model")
_VERSION = re.compile(r"(cg-pump-model(?:-demo)?)/([1-9][0-9]*)")


@dataclass(frozen=True)
class Prediction:
    key: DecisionKey
    probability: float
    threshold: float
    model_version: str

    def signal(self, feature: dict, rules: OptionalRules) -> Signal:
        if self.key != DecisionKey.from_feature(feature):
            return model_signal(feature, None, None, rules)
        # The configured fixture threshold must never replace R5's logged threshold.
        rules = replace(rules, model_score_min=self.threshold)
        return model_signal(feature, self.probability, self.model_version, rules)


def _eligible(feature: dict, exchange: str, demo: bool) -> bool:
    minute = 60 * US_PER_SECOND
    return (
        feature["exchange"] == exchange
        and exchange != "ALL"
        and (not demo or bool(feature.get("replay_run_id")))
        and feature["is_complete"]
        and feature["window_seconds"] == 60
        and feature["window_start_ts_us"] % minute == 0
        and feature["window_end_ts_us"] - feature["window_start_ts_us"] == minute
        and all(
            type(feature.get(name)) in (int, float) and 0 < feature[name] < float("inf")
            for name in ("trade_count", "volume_usd", "baseline_volume_usd", "open", "vwap")
        )
        and all(
            type(feature.get(name)) in (int, float) and isfinite(feature[name])
            for name in ("price_change_pct", "volume_z", "taker_buy_ratio", "high", "low", "close")
        )
    )


@dataclass(frozen=True)
class ModelScorer:
    """The R5 scorer stays local to open()/offline startup, outside keyed Flink state."""

    model: Any
    version: str
    threshold: float
    exchange: str

    def score(self, feature: dict) -> Prediction | None:
        try:
            if not _eligible(
                feature, self.exchange, self.version.startswith("cg-pump-model-demo/")
            ):
                return None
            result = self.model.score(feature)
            if (
                result.model_version != self.version
                or result.threshold != self.threshold
                or type(result.probability) not in (int, float)
                or not 0 <= result.probability <= 1
            ):
                return None
            return Prediction(
                DecisionKey.from_feature(feature), result.probability, self.threshold, self.version
            )
        except Exception as exc:
            # A broken optional branch must not interrupt the rules or leak registry URLs.
            log_kv(_log, logging.WARNING, "model scoring failed", error=type(exc).__name__)
            return None


def _load(uri: str, name: str, version: str):
    # R5 and its dependencies are optional on the rules-only image.
    import mlflow

    from cg_ml.scoring import MlflowSource

    previous = mlflow.get_tracking_uri()
    try:
        # R5 reads the booster from models:/ and the threshold from the tracking server.
        mlflow.set_tracking_uri(uri)
        if mlflow.get_registry_uri() != uri:
            raise ValueError("tracking and registry URIs must agree")
        return MlflowSource(uri, name=name).load(version)
    finally:
        mlflow.set_tracking_uri(previous)


def load_scorer(config: dict | None = None) -> ModelScorer | None:
    """Only load an explicit name/integer pin. A missing artifact leaves rules intact."""
    cfg = load_config() if config is None else config
    detector = cfg.get("detector", {})
    version = detector.get("model_version")
    exchange = detector.get("model_exchange", "binance")
    uri = cfg.get("mlflow", {}).get("tracking_uri")
    pin = _VERSION.fullmatch(version) if isinstance(version, str) else None
    if not pin or not isinstance(uri, str) or not uri.strip():
        log_kv(_log, logging.WARNING, "model disabled, missing registry or valid version pin")
        return None
    if not isinstance(exchange, str) or not exchange.strip() or exchange == "ALL":
        log_kv(_log, logging.WARNING, "model disabled, invalid model exchange")
        return None
    try:
        model = _load(uri, *pin.groups())
        if (
            model.model_version != version
            or type(model.threshold) not in (int, float)
            or not 0 < model.threshold <= 1
        ):
            raise ValueError("invalid registered version or xgb_threshold")
        log_kv(_log, logging.INFO, "loaded model", model_version=version, threshold=model.threshold)
        return ModelScorer(model, version, model.threshold, exchange)
    except Exception as exc:
        log_kv(_log, logging.WARNING, "model unavailable, using rules", error=type(exc).__name__)
        return None
