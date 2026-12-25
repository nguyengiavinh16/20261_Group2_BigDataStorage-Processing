"""Single-decision R3 pipeline. The same reducer runs offline and in keyed Flink state."""

from collections import defaultdict
from dataclasses import dataclass, replace
from math import isfinite
from pathlib import Path

import yaml

from detector.baseline import ScoredFeature
from detector.cases import CaseProgress, advance_case, transition_case
from detector.e10_context import context_pump, first_peak
from detector.e10_score import ScoreSettings, weighted_pump
from detector.features import features_for_window
from detector.model_scoring import Prediction
from detector.onchain import InflowSettings, enrich_pump
from detector.rolling import adaptive_rule, roll, side_volumes
from detector.rules import RuleHit, _reason, evaluate_scored_feature
from detector.signals import (
    DecisionKey,
    OptionalRules,
    Signal,
    cross_venue,
    fuse,
    model_signal,
    wallet_signal,
    wash_stats,
    wash_trading,
)
from detector.window_data import TradeWindow


@dataclass(frozen=True)
class V2Settings:
    adaptive: bool
    preset: str
    e10_buy_ratio: float
    e10_dump_pct: float
    peak: bool
    sequence: bool
    weighted: bool
    score: ScoreSettings
    alert_id_ttl_seconds: int
    history_minutes: int
    min_samples: int
    mad_factor: float
    price_floor_pct: float
    cross: bool
    wash: bool
    wallet: bool
    inflow: InflowSettings
    model: bool
    model_alerts: bool
    rules: OptionalRules


def v2_settings(detector: dict) -> V2Settings | None:
    """Resolve the R3-only defaults once on the driver, never inside a worker."""
    pipeline = detector.get("pipeline", "v1")
    if pipeline == "v1":
        return None
    if pipeline != "v2":
        raise ValueError("detector.pipeline must be v1 or v2")
    defaults = yaml.safe_load(Path(__file__).with_name("v2.yaml").read_text(encoding="utf-8"))
    overrides = detector.get("v2", {})
    if not isinstance(overrides, dict) or not isinstance(overrides.get("rules", {}), dict):
        raise ValueError("detector.v2 and detector.v2.rules must be mappings")
    rules = OptionalRules(**(defaults.pop("rules") | overrides.get("rules", {})))
    wallet = overrides.get("wallet", defaults["wallet"])
    inflow = overrides.get("inflow", {})
    if not isinstance(inflow, dict) or "enabled" in inflow:
        raise ValueError("use detector.v2.wallet to enable detector.v2.inflow")
    inflow_settings = InflowSettings(enabled=wallet, **(defaults.pop("inflow") | inflow))
    if not isinstance(overrides.get("score", {}), dict):
        raise ValueError("detector.v2.score must be a mapping")
    score = ScoreSettings(**(defaults.pop("score") | overrides.get("score", {})))
    settings = V2Settings(
        **(defaults | overrides | {"rules": rules, "inflow": inflow_settings, "score": score})
    )
    if settings.preset not in ("standard", "e10"):
        raise ValueError("detector.v2.preset must be standard or e10")
    if type(settings.alert_id_ttl_seconds) is not int or settings.alert_id_ttl_seconds < 0:
        raise ValueError("alert_id_ttl_seconds must be a non-negative integer")
    if (
        type(settings.e10_buy_ratio) not in (int, float)
        or not 0 < settings.e10_buy_ratio <= 1
        or type(settings.e10_dump_pct) not in (int, float)
        or not -100 < settings.e10_dump_pct < 0
    ):
        raise ValueError("invalid E-10 gates")
    switches = ("adaptive", "cross", "wash", "wallet", "model", "model_alerts", "peak", "sequence")
    for switch in (*switches, "weighted"):
        if type(getattr(settings, switch)) is not bool:
            raise ValueError(f"detector.v2.{switch} must be boolean")
    if settings.model_alerts and not settings.model:
        raise ValueError("detector.v2.model_alerts requires detector.v2.model")
    if (settings.peak or settings.sequence or settings.weighted) and settings.preset != "e10":
        raise ValueError("peak, sequence and weighted require the e10 preset")
    if settings.weighted and (
        settings.e10_buy_ratio <= 0.5 or detector["pump_rule"]["volume_z_min"] <= 0
    ):
        raise ValueError("weighted requires buy target above 0.5 and positive z gate")
    if (
        type(settings.history_minutes) is not int
        or type(settings.min_samples) is not int
        or not 1 <= settings.min_samples <= settings.history_minutes
    ):
        raise ValueError("require 1 <= min_samples <= history_minutes")
    for value in (settings.mad_factor, settings.price_floor_pct):
        if type(value) not in (int, float) or not isfinite(value) or value <= 0:
            raise ValueError("MAD factor and price floor must be positive finite numbers")
    if (
        settings.adaptive
        and settings.price_floor_pct > detector["pump_rule"]["price_change_pct_min"]
    ):
        raise ValueError("adaptive floor exceeds the configured pump threshold")
    return settings


MODEL_RULE_VERSION = "pump-model-v1"


def model_pump(model: Prediction | None, feature: dict) -> RuleHit | None:
    """A pump opened by the model alone (detector.v2.model_alerts). Risk 0.5 at the threshold, 1 at p = 1."""
    if (
        not isinstance(model, Prediction)
        or not model.opens_alert
        or model.probability < model.threshold
        or model.key != DecisionKey.from_feature(feature)
    ):
        return None
    span = 1 - model.threshold
    risk = 1.0 if span <= 0 else 0.5 + 0.5 * (model.probability - model.threshold) / span
    reason = _reason(
        "MODEL_SCORE_HIGH",
        model.probability,
        model.threshold,
        f"{model.model_version} probability above its threshold; no rule fired",
    )
    return RuleHit("PUMP_SUSPECTED", round(min(1.0, risk), 4), MODEL_RULE_VERSION, [reason])


@dataclass(frozen=True)
class MinuteInputs:
    """Private projections of the same snapshot, never included in feature JSON."""

    volumes: tuple[float, float]
    peers: tuple[dict, ...] = ()
    wash: dict | None = None
    peak: tuple[int, float | None] | None = None


def minute_inputs(window: TradeWindow, computed_at_ts_us: int, v2: V2Settings | None):
    features = features_for_window(window, computed_at_ts_us=computed_at_ts_us)
    if v2 is None:
        for feature in features:
            yield feature, None
        return
    venues = defaultdict(list)
    for trade in window.trades:
        venues[trade["exchange"]].append(trade)
    for feature in features:
        venue = feature["exchange"]
        rows = window.trades if venue == "ALL" else venues[venue]
        yield (
            feature,
            MinuteInputs(
                side_volumes(rows),
                tuple(features) if v2.cross and venue != "ALL" else (),
                wash_stats(rows) if v2.wash and venue != "ALL" else None,
                first_peak(rows, feature["high"]) if v2.peak else None,
            ),
        )


@dataclass(frozen=True)
class Decision:
    progress: CaseProgress
    hit: RuleHit | None
    history: list[dict] | None = None
    context: dict | None = None
    signals: tuple[Signal, ...] = ()
    model_version: str | None = None


def decide(
    previous: CaseProgress | None,
    scored: ScoredFeature,
    pump_rule: dict,
    dump_rule: dict,
    *,
    gap_us: int,
    detected_at_ts_us: int,
    v2: V2Settings | None,
    history: list[dict] | None = None,
    model: Prediction | tuple[float, str] | None = None,
) -> Decision:
    """One key, one update. Late revisions refresh history even after an alert."""
    if v2 is None:
        progress, hit = advance_case(previous, scored, pump_rule, dump_rule, gap_us=gap_us)
        if hit is not None:
            hit = enrich_pump(hit, scored, detected_at_ts_us=detected_at_ts_us)
        return Decision(progress, hit)

    feature, minute = scored.feature, scored.minute
    ceiling = pump_rule["price_change_pct_min"]
    if v2.preset == "e10":
        pump_rule = pump_rule | {
            "price_change_pct_min": v2.price_floor_pct,
            "taker_buy_ratio_min": v2.e10_buy_ratio,
            "version": "pump-v2-e10-context" if v2.peak or v2.sequence else "pump-v2-e10",
        }
        dump_rule = dump_rule | {"price_change_pct_max": v2.e10_dump_pct, "version": "dump-v2-e10"}
        if v2.weighted:
            pump_rule["version"] = "pump-v2-e10-weighted"
    context = None
    if minute is not None:
        history, context = roll(
            history,
            feature,
            minute.volumes,
            history_minutes=v2.history_minutes,
            baseline_source=scored.baseline_source,
        )
        if v2.adaptive:
            tuned = adaptive_rule(
                history,
                feature,
                pump_rule,
                min_samples=v2.min_samples,
                mad_factor=v2.mad_factor,
                price_floor_pct=v2.price_floor_pct,
                ceiling_pct=ceiling,
            )
            if tuned != pump_rule:
                pump_rule = tuned | {"version": f"{pump_rule['version']}+mad-v2"}

    # Five-minute context is diagnostic. Reusing its overlapping volume as
    # independent evidence would count the current trades twice.
    signals = []
    if v2.cross:
        signals.append(cross_venue(feature, minute.peers if minute else (), v2.rules))
    if v2.wash:
        signals.append(wash_trading(feature, minute.wash if minute else None, v2.rules))
    if v2.wallet:
        signals.append(wallet_signal(scored, detected_at_ts_us))
    if v2.model:
        if isinstance(model, Prediction):
            signals.append(model.signal(feature, v2.rules))
        else:
            # Explicit score/version tuples are retained for offline fixture tests.
            score, version = model or (None, None)
            signals.append(model_signal(feature, score, version, v2.rules))

    model_version = None

    def evaluate(active: bool) -> RuleHit | None:
        nonlocal model_version
        primary = evaluate_scored_feature(scored, pump_rule, dump_rule, pump_case_open=active)
        if v2.weighted and (primary is None or primary.alert_type == "PUMP_SUSPECTED"):
            primary = weighted_pump(scored, pump_rule, v2.score)
        if primary is None and minute is not None and (v2.peak or v2.sequence):
            primary = context_pump(
                scored,
                pump_rule,
                peak=minute.peak if v2.peak else None,
                peak_gate=ceiling,
                history=history if v2.sequence else None,
            )
        alone = None
        if primary is None and v2.model_alerts:
            primary = alone = model_pump(model if isinstance(model, Prediction) else None, feature)
        if primary is None:
            return None
        signal = Signal.from_hit(feature, primary)
        combined = fuse(signal, signals)
        signals.insert(0, signal)
        model_version = model.model_version if alone else combined.model_version
        return replace(
            primary,
            rule_version=combined.version,
            risk_score=combined.score,
            reasons=list(combined.reasons),
        )

    progress, hit = transition_case(previous, feature, gap_us, evaluate)
    return Decision(progress, hit, history, context, tuple(signals), model_version)
