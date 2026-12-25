"""DET-11 with a look-back model (`cg-pump-model-gold`): alias pins, look-back state, model-only alerts, cooldown."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from cg_ml import scoring
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import US_PER_SECOND
from detector import model_context, model_scoring
from detector.baseline import ScoredFeature
from detector.cases import build_alert
from detector.inflow_simulation import sample
from detector.multibranch import MODEL_RULE_VERSION, decide, v2_settings

MINUTE = 60 * US_PER_SECOND
URI = "sqlite:///det11-gold.db"
BASE = load_config("local", env={})["detector"] | {"pipeline": "v2"}
CFG = BASE | {"v2": {"model": True, "model_alerts": True}}


def _config(version, **detector):
    return {
        "detector": CFG | {"model_version": version} | detector,
        "mlflow": {"tracking_uri": URI},
    }


class FakeGold:
    """Stands in for cg_ml.scoring.PumpScorer of an 18-feature booster."""

    needs_context = True
    cooldown_minutes = 60

    def __init__(self, version="cg-pump-model-gold/1", threshold=0.94, probability=0.97):
        self.model_version, self.threshold, self.probability = version, threshold, probability
        self.contexts = []

    def score(self, feature, context):
        self.contexts.append(context)
        return SimpleNamespace(
            model_version=self.model_version, threshold=self.threshold, probability=self.probability
        )


def _quiet(minute: int) -> dict:
    """A complete binance minute that no rule flags."""
    feature = sample("symbol_features_1m")
    start = feature["window_start_ts_us"] - feature["window_start_ts_us"] % MINUTE + minute * MINUTE
    return feature | {
        "window_start_ts_us": start,
        "window_end_ts_us": start + MINUTE,
        "computed_at_ts_us": start + MINUTE + 1,
        "exchange": "binance",
        "volume_z": 0.1,
        "price_change_pct": 0.05,
    }


def _run(features, scorer, detector=CFG):
    """The DetectCases steps for one key, without Flink."""
    v2 = v2_settings(detector)
    progress, history, lookback, alerts = None, None, None, []
    for feature in features:
        validate(feature, "symbol_features_1m.v1")
        prediction, lookback = model_context.predict(scorer, lookback, feature, v2.model_alerts)
        result = decide(
            progress,
            ScoredFeature(feature, "redis", "hit"),
            detector["pump_rule"],
            detector["dump_rule"],
            gap_us=detector["case_merge_minutes"] * MINUTE,
            detected_at_ts_us=feature["computed_at_ts_us"],
            v2=v2,
            history=history,
            model=prediction,
        )
        lookback = model_context.after_decision(lookback, result.hit, feature)
        progress, history = result.progress, result.history
        if result.hit:
            alert = build_alert(
                result.hit,
                feature,
                progress.case.case_id,
                model_version=result.model_version,
                detected_at_ts_us=feature["computed_at_ts_us"],
            )
            validate(alert, "alert.v1")
            alerts.append(alert)
    return alerts


def test_keep_minutes_match_the_model_look_back():
    assert model_context.KEEP_MINUTES == scoring.CONTEXT_MINUTES


@pytest.mark.parametrize(
    "version,load",
    [
        ("cg-pump-model-gold/3", ("cg-pump-model-gold", "3")),
        ("cg-pump-model/7", ("cg-pump-model", "7")),
    ],
)
def test_integer_pins_load_once(monkeypatch, version, load):
    fake = Mock(return_value=FakeGold(version))
    monkeypatch.setattr(model_scoring, "_load", fake)
    scorer = model_scoring.load_scorer(_config(version))
    assert scorer.version == version and scorer.needs_context and scorer.cooldown_minutes == 60
    fake.assert_called_once_with(URI, *load)


@pytest.mark.parametrize(
    "version",
    ["cg-pump-model-gold", "cg-pump-model-gold@", "cg-pump-model-gold@Champion", "x@champion"],
)
def test_malformed_alias_never_contacts_registry(monkeypatch, version):
    for name in ("_load", "_resolve"):
        monkeypatch.setattr(model_scoring, name, Mock(side_effect=AssertionError))
    assert model_scoring.load_scorer(_config(version)) is None


def test_alias_follows_the_registry_and_keeps_the_model_on_failure(monkeypatch):
    clock = [0.0]
    resolve = Mock(side_effect=["1", "1", "2", RuntimeError("registry down")])
    load = Mock(side_effect=lambda uri, name, number: FakeGold(f"{name}/{number}"))
    monkeypatch.setattr(model_scoring, "_resolve", resolve)
    monkeypatch.setattr(model_scoring, "_load", load)
    scorer = model_scoring.load_scorer(
        _config("cg-pump-model-gold@champion", model_reload_seconds=60)
    )
    monkeypatch.setattr(scorer, "_clock", lambda: clock[0])
    feature = _quiet(0)
    assert scorer.score(feature, [0.0] * 11).model_version == "cg-pump-model-gold/1"
    clock[0] = 30  # inside the interval: the registry is not asked
    scorer.score(feature, [0.0] * 11)
    assert resolve.call_count == 1
    clock[0] = 61  # same version: no new download
    scorer.score(feature, [0.0] * 11)
    assert load.call_count == 1
    clock[0] = 122  # promoted: the new version is loaded
    assert scorer.score(feature, [0.0] * 11).model_version == "cg-pump-model-gold/2"
    clock[0] = 183  # registry outage: version 2 stays
    assert scorer.score(feature, [0.0] * 11).model_version == "cg-pump-model-gold/2"
    resolve.assert_called_with(URI, "cg-pump-model-gold", "champion")


def test_look_back_model_is_skipped_without_context(monkeypatch):
    model = FakeGold()
    monkeypatch.setattr(model_scoring, "_load", Mock(return_value=model))
    scorer = model_scoring.load_scorer(_config("cg-pump-model-gold/1"))
    assert scorer.score(_quiet(0)) is None
    assert scorer.score(_quiet(0) | {"is_complete": False}, [0.0] * 11) is None
    assert model.contexts == []


def test_model_opens_a_pump_alone_then_waits_for_its_cooldown(monkeypatch):
    model = FakeGold(probability=0.97)
    monkeypatch.setattr(model_scoring, "_load", Mock(return_value=model))
    scorer = model_scoring.load_scorer(_config("cg-pump-model-gold/1"))
    alerts = _run([_quiet(m) for m in range(0, 485)], scorer)
    # silent until the 6 h look-back is known, then the 60 min cooldown: minutes 360, 420 and 480
    starts = [(a["window_start_ts_us"] - _quiet(0)["window_start_ts_us"]) // MINUTE for a in alerts]
    assert starts == [360, 420, 480]
    first = alerts[0]
    assert first["alert_type"] == "PUMP_SUSPECTED" and first["rule_version"] == MODEL_RULE_VERSION
    assert first["model_version"] == "cg-pump-model-gold/1"
    assert [r["code"] for r in first["reasons"]] == ["MODEL_SCORE_HIGH"]
    assert first["risk_score"] == pytest.approx(0.5 + 0.5 * (0.97 - 0.94) / 0.06, abs=1e-4)
    # the look-back grows minute by minute and is passed to the model
    assert len(model.contexts) == 485 and all(len(c) == 11 for c in model.contexts)
    assert all(v != v for v in model.contexts[0])  # nothing before the first minute: NaN, not zero


def test_flag_off_keeps_the_model_as_supporting_evidence(monkeypatch):
    monkeypatch.setattr(model_scoring, "_load", Mock(return_value=FakeGold(probability=0.99)))
    detector = BASE | {"v2": {"model": True}}
    config = {
        "detector": detector | {"model_version": "cg-pump-model-gold/1"},
        "mlflow": {"tracking_uri": URI},
    }
    scorer = model_scoring.load_scorer(config)
    assert _run([_quiet(m) for m in range(30)], scorer, detector) == []


def test_below_threshold_never_alerts(monkeypatch):
    monkeypatch.setattr(model_scoring, "_load", Mock(return_value=FakeGold(probability=0.93)))
    scorer = model_scoring.load_scorer(_config("cg-pump-model-gold/1"))
    assert _run([_quiet(m) for m in range(30)], scorer) == []


def test_model_alerts_need_the_model_branch():
    with pytest.raises(ValueError, match="model_alerts requires"):
        v2_settings(BASE | {"v2": {"model_alerts": True}})


def test_revision_replaces_the_minute_and_old_minutes_are_dropped():
    state = None
    for m in range(400):
        state = model_context.observe(state, _quiet(m), model_context.KEEP_MINUTES)
    assert len(state.rows) == model_context.KEEP_MINUTES + 1  # t - 6 h .. t
    revised = _quiet(399) | {"close": 123.0}
    state = model_context.observe(state, revised, model_context.KEEP_MINUTES)
    assert state.rows[-1][3] == 123.0 and len(state.rows) == model_context.KEEP_MINUTES + 1
    assert model_context.observe(state, _quiet(400) | {"is_complete": False}, 360) is state
