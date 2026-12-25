"""Bounded, ordered replay. Only a pinned, enabled model needs its registry at startup."""

import json
from collections import defaultdict
from dataclasses import replace

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import US_PER_SECOND, floor_to_window, now_us
from detector import model_context
from detector.baseline import BaselineSettings, RedisBaselineReader, ScoredFeature, score_feature
from detector.cases import build_alert
from detector.features import feature_key
from detector.historical_data import MINUTE_US
from detector.model_scoring import load_scorer
from detector.multibranch import decide, minute_inputs, v2_settings
from detector.validation import validate_trade_timestamps
from detector.window_data import TradeWindow


def replay_features(data: dict, detector: dict, run_id: str) -> list[ScoredFeature]:
    """Compute causal features once per history, independently of the trial rules."""
    settings = BaselineSettings(**detector.get("baseline", {}))
    v2 = v2_settings(detector)
    snapshots = {key: json.dumps(value) for key, value in data["snapshots"].items()}
    reader = RedisBaselineReader(snapshots.get, settings, redis_errors=())
    windows = defaultdict(list)
    seen = set()
    for trade in data["trades"]:
        row = trade | {"replay_run_id": run_id, "ingest_ts_us": now_us()}
        validate(row, "canonical_trade.v1")
        validate_trade_timestamps(
            row, now_ts_us=now_us(), max_future_seconds=detector["watermark_seconds"]
        )
        if row["event_id"] in seen:
            continue
        seen.add(row["event_id"])
        start = floor_to_window(row["event_ts_us"], 60)
        windows[start, row["symbol"]].append(row)

    ema, features = {}, []
    for (start, symbol), trades in sorted(windows.items()):
        window = TradeWindow(symbol, run_id, start, start + MINUTE_US, tuple(trades), (), ())
        for feature, minute in minute_inputs(window, now_us(), v2):
            key = feature_key(feature)
            scored, ema[key] = score_feature(
                feature, reader.lookup(feature), ema.get(key), settings
            )
            if scored.baseline_source == "redis":
                scored = replace(scored, baseline_source="snapshot")
            validate(scored.feature, "symbol_features_1m.v1")
            features.append(replace(scored, minute=minute))
    return features


def replay_alerts(features: list[ScoredFeature], detector: dict, *, observe=None) -> list[dict]:
    """Start fresh cases for every trial, even when the scored windows are reused."""
    cases, histories, lookbacks, alerts = {}, {}, {}, []
    v2 = v2_settings(detector)
    scorer = load_scorer(load_config() | {"detector": detector}) if v2 and v2.model else None
    for scored in features:
        key = feature_key(scored.feature)
        detected_at = now_us()
        prediction = None
        if scorer:
            prediction, lookbacks[key] = model_context.predict(
                scorer, lookbacks.get(key), scored.feature, v2.model_alerts
            )
        result = decide(
            cases.get(key),
            scored,
            detector["pump_rule"],
            detector["dump_rule"],
            gap_us=detector["case_merge_minutes"] * 60 * US_PER_SECOND,
            detected_at_ts_us=detected_at,
            history=histories.get(key),
            v2=v2,
            model=prediction,
        )
        if scorer:
            lookbacks[key] = model_context.after_decision(
                lookbacks[key], result.hit, scored.feature
            )
        cases[key] = result.progress
        histories[key] = result.history
        if observe is not None:
            observe(scored.feature, result)
        if result.hit:
            alert = build_alert(
                result.hit,
                scored.feature,
                cases[key].case.case_id,
                model_version=result.model_version,
                detected_at_ts_us=detected_at,
            )
            validate(alert, "alert.v1")
            alerts.append(alert)
    return alerts


def replay_records(data: dict, detector: dict, run_id: str) -> dict:
    """Use one event per call. Never reuse EMA, cases or snapshots across runs."""
    features = replay_features(data, detector, run_id)
    # Diagnostics belong to the local wrapper, never the Kafka contract.
    return {
        "features": [
            {"record": f.feature, "baseline_source": f.baseline_source, "lookup": f.redis_status}
            for f in features
        ],
        "alerts": [{"record": alert} for alert in replay_alerts(features, detector)],
    }
