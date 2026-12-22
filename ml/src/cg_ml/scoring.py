"""Online scoring of `cg-pump-model` (MLS-09). This is the interface the detector uses for DET-11.

Contract between R5 (model) and R3 (detector):

    input   one SymbolFeatures1m record (dict, contracts/schemas/symbol_features_1m.v1.schema.json).
            Every feature is derived from that single record, so the detector keeps no extra state.
            Feature names AND order are FEATURE_COLUMNS; a model whose booster was trained on any
            other list/order is rejected when loaded (ModelContractError), never silently misused.
    output  ModelScore(probability in 0..1, threshold, model_version)
            model_version is "<registered name>/<version>", the format of alert.v1 `model_version`.
            ModelScore.as_reason() is the `MODEL_SCORE_HIGH` entry for alert.reasons.
    reload  ReloadingScorer re-reads the registry every `interval_s`; a failed reload keeps the
            model in use. With no model at all, current() is None and the detector runs rules only
            (alert.model_version stays null).

feature_vector() is pure Python (no pandas) so it can run inside the detector image. It must give
the same numbers as cg_ml.training.dataset.build_features: tests/test_scoring.py proves it row by
row, and proves online probabilities equal offline predict_proba.
"""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

log = logging.getLogger("cg.scoring")

MODEL_NAME = "cg-pump-model"
REASON_CODE = "MODEL_SCORE_HIGH"
# Same names and order as cg_ml.training.dataset.FEATURE_COLUMNS (a test fails if they drift).
FEATURE_COLUMNS = (
    "price_change_pct",
    "volume_z",
    "taker_buy_ratio",
    "log_trade_count",
    "log_volume_ratio",
    "range_pct",
    "close_vs_vwap_pct",
)
NAN = float("nan")


class ModelContractError(ValueError):
    """The model does not take FEATURE_COLUMNS in this order."""


# ---------- features (pure Python mirror of dataset.build_features) ----------
def _num(value: Any) -> float:
    """pandas.to_numeric(errors='coerce'): None / unparsable → NaN."""
    if value is None:
        return NAN
    try:
        return float(value)
    except (TypeError, ValueError):
        return NAN


def _positive(x: float) -> float:
    return x if x > 0 else NAN  # NaN > 0 is False → NaN


def _div(a: float, b: float) -> float:
    return NAN if math.isnan(a) or math.isnan(b) else a / b


def _log1p(x: float) -> float:
    if math.isnan(x) or x < -1:
        return NAN
    return -math.inf if x == -1 else math.log1p(x)


def feature_vector(record: Mapping[str, Any]) -> list[float]:
    """FEATURE_COLUMNS values for one SymbolFeatures1m record; missing inputs are NaN."""
    get = lambda name: _num(record.get(name))  # noqa: E731
    open_, vwap = _positive(get("open")), _positive(get("vwap"))
    baseline = _positive(get("baseline_volume_usd"))
    close, high, low = get("close"), get("high"), get("low")
    return [
        get("price_change_pct"),
        get("volume_z"),
        get("taker_buy_ratio"),
        _log1p(get("trade_count")),
        _log1p(_div(get("volume_usd"), baseline)),
        _div(high - low, open_) * 100,
        _div(close - vwap, vwap) * 100,
    ]


# ---------- scoring ----------
@dataclass(frozen=True)
class ModelScore:
    probability: float
    threshold: float | None
    model_version: str

    @property
    def is_high(self) -> bool:
        return self.threshold is not None and self.probability >= self.threshold

    def as_reason(self) -> dict:
        """Entry for alert.reasons (alert.v1: code, value, threshold)."""
        return {"code": REASON_CODE, "value": self.probability, "threshold": self.threshold}


class PumpScorer:
    """An XGBoost booster plus the version and alert threshold it was registered with."""

    def __init__(self, booster, model_version: str, threshold: float | None):
        names = list(booster.feature_names or [])
        if names != list(FEATURE_COLUMNS):
            raise ModelContractError(
                f"{model_version} expects features {names}, detector sends {list(FEATURE_COLUMNS)}"
            )
        self._booster = booster
        self.model_version = model_version
        self.threshold = threshold

    def score_many(self, records: Iterable[Mapping[str, Any]]) -> list[ModelScore]:
        import numpy as np
        import xgboost as xgb

        rows = [feature_vector(r) for r in records]
        if not rows:
            return []
        matrix = xgb.DMatrix(
            np.asarray(rows, dtype="float32"), feature_names=list(FEATURE_COLUMNS)
        )  # float32 + NaN as missing, exactly like training
        probs = self._booster.predict(matrix)
        return [ModelScore(float(p), self.threshold, self.model_version) for p in probs]

    def score(self, record: Mapping[str, Any]) -> ModelScore:
        return self.score_many([record])[0]


# ---------- registry ----------
class MlflowSource:
    """Reads the latest registered version of `cg-pump-model` and the threshold logged with it."""

    def __init__(self, tracking_uri: str, name: str = MODEL_NAME):
        self.tracking_uri, self.name = tracking_uri, name

    def _client(self):
        from mlflow import MlflowClient

        return MlflowClient(tracking_uri=self.tracking_uri, registry_uri=self.tracking_uri)

    def latest_version(self) -> str | None:
        client = self._client()
        versions = client.search_model_versions(f"name='{self.name}'")
        if versions and self.name == MODEL_NAME:
            champion = client.get_registered_model(self.name).aliases.get("champion")
            if champion is not None:
                return str(champion)
        # Worker candidates wait for review; a newer candidate must not replace champion.
        versions = [v for v in versions if v.tags.get("validation_status") != "awaiting_review"]
        return str(max(int(v.version) for v in versions)) if versions else None

    def load(self, version: str) -> PumpScorer:
        import mlflow
        import mlflow.xgboost

        # models:/ resolves through the process-wide tracking URI (the registry follows it). Do not
        # pin the registry separately: that would hijack every other MLflow use in this process.
        mlflow.set_tracking_uri(self.tracking_uri)
        booster = mlflow.xgboost.load_model(f"models:/{self.name}/{version}")
        run_id = self._client().get_model_version(self.name, version).run_id
        params = self._client().get_run(run_id).data.params if run_id else {}
        raw = params.get("xgb_threshold")  # logged by cg_ml.training.train.log_to_mlflow
        threshold = float(raw) if raw not in (None, "") else None
        return PumpScorer(booster, f"{self.name}/{version}", threshold)


class ReloadingScorer:
    """Hands the detector the current scorer; checks the registry at most every `interval_s`."""

    def __init__(
        self, source, *, interval_s: float = 300.0, clock: Callable[[], float] = time.monotonic
    ):
        self._source, self._interval, self._clock = source, interval_s, clock
        self._scorer: PumpScorer | None = None
        self._next_check = 0.0

    def current(self) -> PumpScorer | None:
        now = self._clock()
        if now >= self._next_check:
            self._next_check = now + self._interval
            self._refresh()
        return self._scorer

    def _refresh(self) -> None:
        try:
            version = self._source.latest_version()
            if version is None:
                return
            current = self._scorer.model_version.rsplit("/", 1)[-1] if self._scorer else None
            if version != current:
                self._scorer = self._source.load(version)
                log.info("loaded %s", self._scorer.model_version)
        except Exception as exc:  # noqa: BLE001  a registry outage must not stop detection
            log.warning("model reload failed, keeping %s: %s", self._scorer_name(), exc)

    def _scorer_name(self) -> str:
        return self._scorer.model_version if self._scorer else "no model"


def promote(tracking_uri: str, version: str) -> None:
    """Release a reviewed, explicitly pinned XGBoost version or roll back to that pin."""
    source = MlflowSource(tracking_uri)
    scorer = source.load(version)
    if scorer.threshold is None or not 0 < scorer.threshold < 1:
        raise ModelContractError("a released model needs a valid logged threshold")
    client = source._client()
    client.set_registered_model_alias(MODEL_NAME, "champion", str(version))
    client.set_model_version_tag(MODEL_NAME, str(version), "validation_status", "approved")


def main(argv=None) -> None:
    import argparse

    from cryptoguard_common.config import load_config

    parser = argparse.ArgumentParser(description="Release a reviewed cg-pump-model version")
    parser.add_argument("--promote", required=True)
    args = parser.parse_args(argv)
    promote(load_config()["mlflow"]["tracking_uri"], args.promote)


if __name__ == "__main__":
    main()
