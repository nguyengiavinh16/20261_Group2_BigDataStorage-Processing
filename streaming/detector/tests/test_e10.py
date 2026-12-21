"""E-10 is opt-in. Its adaptive branch may raise the price gate in a volatile market."""

import json
import os
from dataclasses import replace
from pathlib import Path

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.timeutil import US_PER_SECOND
from detector.baseline import ScoredFeature
from detector.e10_context import first_peak
from detector.historical_data import check_budget, event_catalog, load_historical_data
from detector.multibranch import MinuteInputs, decide, v2_settings
from detector.offline_replay import replay_alerts, replay_records
from detector.rule_calibration import trial_configs
from detector.v2_evaluation import _variants, select_events

CFG = load_config("local", env={})
BASE = CFG["detector"]
E10 = _variants(BASE)["v2-e10"]
MINUTE = 60 * US_PER_SECOND


def _row(index=0, **overrides):
    sample = contracts_dir() / "samples" / "symbol_features_1m.valid.jsonl"
    market = json.loads(sample.read_bytes().splitlines()[0])
    start = market["window_start_ts_us"] + index * MINUTE
    f = (
        market
        | {
            "trade_count": 20,
            "price_change_pct": 5.0,
            "volume_z": 5.0,
            "taker_buy_ratio": 0.7,
            "window_start_ts_us": start,
            "window_end_ts_us": start + MINUTE,
            "replay_run_id": "threshold-test",
        }
        | overrides
    )
    validate(f, "symbol_features_1m.v1")
    return ScoredFeature(f, "redis", "hit", minute=MinuteInputs((7, 10)))


def test_default_unchanged_and_fallback_gates_match_e10():
    assert v2_settings(BASE) is None
    rows = [_row(), _row(1, price_change_pct=-10)]
    assert not replay_alerts(rows, BASE)
    assert not replay_alerts(rows, _variants(BASE)["combined"])
    expected = replay_alerts(rows, trial_configs(BASE)["E-10"])
    actual = replay_alerts(rows, E10)
    assert [a["rule_version"] for a in actual] == ["pump-v2-e10", "dump-v2-e10"]
    for a, b in zip(actual, expected, strict=True):
        validate(a, "alert.v1")
        for key in ("reasons", "risk_score", "severity", "case_id", "evidence"):
            assert a[key] == b[key]
    assert not replay_alerts([rows[1]], E10)
    assert not replay_alerts([replace(rows[0], baseline_source=None)], E10)


@pytest.mark.parametrize(
    "bad",
    [
        {"volume_z": 4.99},
        {"taker_buy_ratio": 0.699},
        {"trade_count": 19},
        {"price_change_pct": 4.999},
        {"volume_usd": None, "volume_z": None},
        {"taker_buy_ratio": None},
    ],
)
def test_e10_requires_all_inputs(bad):
    assert not replay_alerts([_row(**bad)], E10)


def test_e10_uses_bounded_mad_above_floor():
    opt = replace(v2_settings(E10), min_samples=3)
    history = None
    for i, pct in enumerate((-3, 0, 3, 10, 16)):
        step = decide(
            None,
            _row(i, price_change_pct=pct),
            BASE["pump_rule"],
            BASE["dump_rule"],
            gap_us=0,
            detected_at_ts_us=0,
            v2=opt,
            history=history,
        )
        history = step.history
        if i < 4:
            assert step.hit is None
    assert step.hit.rule_version == "pump-v2-e10+mad-v2"
    assert step.hit.reasons[1]["threshold"] == 15


def _context(**flags):
    return E10 | {"v2": E10["v2"] | flags}


def test_weighted_confirmations_are_opt_in_and_bounded():
    row = _row(volume_z=15, price_change_pct=8, taker_buy_ratio=0.6)
    assert not replay_alerts([row], E10)
    cfg = _context(weighted=True)
    (a,) = replay_alerts([row], cfg)
    validate(a, "alert.v1")
    assert a["rule_version"] == "pump-v2-e10-weighted"
    assert a["risk_score"] == 0.85
    assert a["reasons"][2]["threshold"] == 0.5
    assert "required 0.75" in a["reasons"][2]["description"]
    assert not replay_alerts([_row()], cfg)
    assert not replay_alerts([row], _context(weighted=True, score={"minimum": 0.9}))
    (saturated,) = replay_alerts([_row(volume_z=1000, price_change_pct=50)], cfg)
    validate(saturated, "alert.v1")
    assert saturated["risk_score"] == 1


@pytest.mark.parametrize(
    "bad",
    [
        {"volume_z": 4.99},
        {"price_change_pct": 4.99},
        {"trade_count": 19},
        {"taker_buy_ratio": 0.5},
        {"taker_buy_ratio": None},
        {"volume_usd": None},
        {"is_complete": False},
    ],
)
def test_weighted_requires_complete_evidence(bad):
    row = _row(**({"volume_z": 100, "price_change_pct": 20} | bad))
    assert not replay_alerts([row], _context(weighted=True))


@pytest.mark.parametrize(
    "bad", [{"price_weight": 0.9}, {"volume_cap": 0.99}, {"minimum": True}, {"minimum": 1.1}]
)
def test_weighted_config_rejects_invalid_values(bad):
    with pytest.raises(ValueError):
        v2_settings(_context(weighted=True, score=bad))


def test_weighted_preserves_peak_and_case_dump():
    row = _row(open=100, high=116, close=100, price_change_pct=0, taker_buy_ratio=0.4)
    row = replace(row, minute=MinuteInputs((4, 10), peak=(20, 0.9)))
    cfg = _context(weighted=True, peak=True)
    pump, dump = replay_alerts([row, _row(1, price_change_pct=-10)], cfg)
    for alert in (pump, dump):
        validate(alert, "alert.v1")
    assert pump["rule_version"] == "pump-v2-e10-weighted"
    assert "First high" in pump["reasons"][1]["description"]
    assert dump["alert_type"] == "DUMP_PHASE" and dump["case_id"] == pump["case_id"]


def test_peak_is_first_high_in_event_order_and_excludes_reversal():
    trades = [
        {
            "event_ts_us": i,
            "trade_id": str(i),
            "price": 100 if i < 19 else 116,
            "qty": 1 if i < 20 else 90,
            "taker_side": "buy" if i < 20 else "sell",
        }
        for i in range(21)
    ]
    peak = first_peak(reversed(trades), 116)
    assert peak == (20, 1.0)
    row = _row(
        open=100, high=116, close=100, price_change_pct=0, trade_count=21, taker_buy_ratio=0.18
    )
    row = replace(row, minute=MinuteInputs((20, 110), peak=peak))
    assert not replay_alerts([row], E10)
    cfg = _context(peak=True)
    (alert,) = replay_alerts([row], cfg)
    validate(alert, "alert.v1")
    assert alert["rule_version"] == "pump-v2-e10-context"
    assert alert["reasons"][1]["value"] == 16
    assert row.feature["price_change_pct"] == 0
    for bad in ((19, 1), (20, None), (20, 0.69)):
        assert not replay_alerts([replace(row, minute=MinuteInputs((20, 110), peak=bad))], cfg)
    for bad in ({"is_complete": False}, {"volume_z": 4.99}, {"high": 114}):
        assert not replay_alerts([replace(row, feature=row.feature | bad)], cfg)


def test_sequence_needs_adjacent_scored_minutes_and_buys_in_both():
    prev = _row(open=100, close=101, price_change_pct=1)
    current = _row(1, open=101, close=106, price_change_pct=4.95, volume_z=2)
    cfg = _context(sequence=True)
    assert not replay_alerts([prev, current], E10)
    (alert,) = replay_alerts([prev, current], cfg)
    validate(alert, "alert.v1")
    assert alert["window_start_ts_us"] == current.feature["window_start_ts_us"]
    assert alert["reasons"][0]["description"].startswith("Previous minute")
    assert alert["reasons"][1]["value"] == 6
    assert current.feature["volume_z"] == 2
    for invalid in (
        _row(-1, open=100, price_change_pct=1),
        replace(prev, baseline_source="ema"),
        replace(prev, minute=MinuteInputs((6, 10))),
        replace(prev, feature=prev.feature | {"volume_z": 4.99}),
        replace(prev, feature=prev.feature | {"is_complete": False}),
    ):
        assert not replay_alerts([invalid, current], cfg)
    for bad in ({"taker_buy_ratio": 0.69}, {"volume_z": None}, {"trade_count": 19}):
        assert not replay_alerts([prev, replace(current, feature=current.feature | bad)], cfg)


def test_context_flags_are_e10_only():
    with pytest.raises(ValueError, match="e10"):
        v2_settings(_context(peak=True, preset="standard"))
    with pytest.raises(ValueError, match="boolean"):
        v2_settings(_context(sequence="true"))


def test_independent_batches_are_disjoint_and_budget_checked():
    seen = set(event_catalog())
    all_events = []
    for name in ("new1", "new2", "new3"):
        events = select_events(False, name)
        check_budget(events, CFG["data_budget"])
        assert len(events) == 2 and all(e.base not in seen for e in events)
        seen.update(e.base for e in events)
        all_events.extend(events)
    with pytest.raises(ValueError, match="budget"):
        check_budget(all_events, CFG["data_budget"])
    with pytest.raises(ValueError):
        select_events(True, "new1")


@pytest.mark.parametrize(
    "options",
    [{"preset": "bad"}, {"e10_dump_pct": 0}, {"e10_buy_ratio": 1.1}, {"alert_id_ttl_seconds": -1}],
)
def test_invalid_settings(options):
    with pytest.raises(ValueError):
        v2_settings(BASE | {"pipeline": "v2", "v2": options})


@pytest.mark.integration
def test_e10_kafka_flink_matches_python(monkeypatch):
    from detector.demo import _run_once, equivalence_key

    kafka = os.getenv("CG_DETECTOR_TEST_KAFKA")
    redis = os.getenv("CG_DETECTOR_TEST_REDIS_URL")
    path = os.getenv("CG_DETECTOR_TEST_INDEPENDENT")
    if not (kafka and redis and path and os.getenv("CG_FLINK_JARS")):
        pytest.skip("Needs independent cache, disposable Kafka/Redis and Flink connector")
    for key, value in {
        "KAFKA__BOOTSTRAP_SERVERS": kafka,
        "REDIS__REPLAY_URL": redis,
        "DETECTOR__PIPELINE": "v2",
        "DETECTOR__V2__PRESET": "e10",
        "DETECTOR__V2__WASH": "true",
        "DETECTOR__V2__CROSS": "true",
    }.items():
        monkeypatch.setenv(f"CG_{key}", value)
    config = load_config("local")
    for batch in ("new1", "new2", "new3"):
        events = select_events(False, batch)
        check_budget(events, config["data_budget"])
        for event in events:
            data = load_historical_data(Path(path), config["data_budget"], event, cache_only=True)
            expected = replay_records(data, config["detector"], "python-check")
            summary, actual = _run_once(config, data, speed=0)
            summary.pop("alert_rows")
            assert all(
                equivalence_key(actual[k]) == equivalence_key(expected[k], offline=True)
                for k in expected
            )
            print("E10_RESULT", json.dumps(summary | {"symbol": event.symbol}), flush=True)
