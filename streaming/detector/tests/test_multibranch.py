"""DET-02/05/06. V1 parity, optional evidence, corrections and case boundaries."""

import json
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.features import severity
from cryptoguard_common.timeutil import US_PER_SECOND
from detector.cases import build_alert
from detector.demo import equivalence_key
from detector.multibranch import decide, v2_settings
from detector.offline_replay import replay_alerts, replay_features, replay_records
from detector.onchain import InflowSettings, InflowWindow, attach_inflow

CFG = load_config("local", env={})["detector"]
V2 = CFG | {"pipeline": "v2"}
MINUTE = 60 * US_PER_SECOND


def _data():
    path = Path(__file__).with_name("fixtures") / "pump_dump_trades.jsonl"
    return {
        "trades": [json.loads(row) for row in path.read_bytes().splitlines()],
        "snapshots": {
            f"baseline:BTC-USDT:{venue}:10": {
                "mean_volume_usd": mean,
                "std_volume_usd": 200,
                "n_windows": 20,
                "as_of_date": "2025-12-31",
            }
            for venue, mean in (("binance", 1000), ("ALL", 1200))
        },
    }


@pytest.mark.parametrize("variant", ["original", "reversed", "duplicate"])
def test_pump_only_parity(variant):
    data = _data()
    expected = replay_records(data, CFG, "v1")
    assert v2_settings(CFG) is None
    assert len(data["trades"]) == 26
    if variant == "reversed":
        data["trades"].reverse()
    elif variant == "duplicate":
        data["trades"].append(data["trades"][1])
    actual = replay_records(data, V2 | {"v2": {"adaptive": False}}, "v2")
    assert [len(actual[k]) for k in ("features", "alerts")] == [8, 4]
    for kind in actual:
        assert equivalence_key(actual[kind]) == equivalence_key(expected[kind])
    for row in actual["alerts"]:
        assert UUID(row["record"]["alert_id"]).version == 4


def test_optional_signals_share_the_same_window_and_keep_one_decision():
    cfg = V2 | {"v2": {"cross": True, "wash": True, "model": True, "wallet": True}}
    # This regression fixture has a single OKX print. The default liquidity
    # guard is tested separately, here opt into the original one-print comparison.
    cfg["v2"]["rules"] = {"cross_min_trades": 1}
    features = replay_features(_data(), cfg, "one")
    observations = []
    alerts = replay_alerts(features, cfg, observe=lambda _, d: observations.append(d))
    assert len(alerts) == 4 and len(observations) == 8
    assert len({(a["case_id"], a["window_start_ts_us"]) for a in alerts}) == 4
    crossed = [
        a for a in alerts if any(r["code"] == "CROSS_VENUE_DIVERGENCE" for r in a["reasons"])
    ]
    assert [(a["exchange"], a["alert_type"]) for a in crossed] == [("binance", "PUMP_SUSPECTED")]
    assert all(d.context["observed_minutes"] <= 3 for d in observations)
    assert all(a["model_version"] is None for a in alerts)
    assert not any("wash" in a["rule_version"] for a in alerts)
    assert any(s.branch == "wash" and s.eligible for d in observations for s in d.signals)
    assert all(f.feature["window_seconds"] == 60 for f in features)


def _venue():
    return [s for s in replay_features(_data(), V2, "x") if s.feature["exchange"] == "binance"]


def _step(scored, previous=None, **overrides):
    return decide(
        previous.progress if previous else None,
        scored,
        CFG["pump_rule"],
        CFG["dump_rule"],
        history=previous.history if previous else None,
        gap_us=CFG["case_merge_minutes"] * MINUTE,
        detected_at_ts_us=scored.feature["computed_at_ts_us"],
        **({"v2": v2_settings(V2)} | overrides),
    )


def test_frozen_evidence_on_late_correction_and_no_double_pump():
    _, pump, _ = _venue()
    first = _step(pump)
    alert = build_alert(first.hit, pump.feature, first.progress.case.case_id)
    validate(alert, "alert.v1")
    update = replace(pump, feature=pump.feature | {"is_complete": False, "volume_usd": 2500})
    revision = _step(update, first)
    assert revision.progress == first.progress and revision.hit is None
    assert len(revision.history) == 1 and revision.context["volume_usd"] == 2500
    assert alert["evidence"]["volume_usd"] == 2215 and alert["evidence"]["is_complete"]


def _move(scored, minutes):
    f = scored.feature.copy()
    for key in ("window_start_ts_us", "window_end_ts_us"):
        f[key] += minutes * MINUTE
    return replace(scored, feature=f)


@pytest.mark.parametrize("gap", [30, 31])
def test_v2_case_deadline(gap):
    _, pump, dump = _venue()
    first = _step(pump)
    second = _step(_move(dump, gap), first)
    assert (second.hit is not None) == (gap == 30)
    new = _step(_move(pump, gap + 1), first)
    assert (new.progress.case.case_id == first.progress.case.case_id) == (gap == 30)


def test_realistic_mock_scores_never_open_a_case_alone():
    quiet, pump, _ = _venue()
    cfg = v2_settings(V2 | {"v2": {"wallet": True, "model": True}})
    flags = InflowSettings(10, 0.6, 20000, 0.05, 2, "wallet-test", enabled=True)
    for row in (quiet, pump):
        live = replace(row, feature=row.feature | {"replay_run_id": None})
        cutoff = live.feature["computed_at_ts_us"]
        window = InflowWindow(flags, live.feature["window_end_ts_us"], cutoff)
        enriched = attach_inflow(live, Decimal(25000), window)
        result = _step(enriched, v2=cfg, model=(0.98, "fixture/1"))
        if row is quiet:
            assert result.hit is None and result.progress.case is None
            continue
        alert = build_alert(
            result.hit, live.feature, result.progress.case.case_id, result.model_version, cutoff
        )
        validate(alert, "alert.v1")
        assert alert["model_version"] == "fixture/1"
        assert alert["severity"] == severity(alert["risk_score"])
        assert {r["code"] for r in alert["reasons"]} >= {
            "MODEL_SCORE_HIGH",
            "RISKY_INFLOW_TO_EXCHANGE",
        }
        assert _step(enriched).hit == _step(live).hit


def test_causal_price_rule_changes_a_decision_only_after_warmup():
    _, pump, _ = _venue()
    settings = v2_settings(V2 | {"v2": {"min_samples": 3}})
    previous = None
    for offset, move in enumerate((1, 0, -1)):
        row = _move(pump, offset - 3)
        previous = _step(
            replace(row, feature=row.feature | {"price_change_pct": move}), previous, v2=settings
        )
        assert previous.hit is None
    current = replace(pump, feature=pump.feature | {"price_change_pct": 8})
    assert _step(current, v2=settings).hit is None
    hit = _step(current, previous, v2=settings).hit
    assert hit.rule_version.endswith("+mad-v2") and hit.reasons[1]["threshold"] == 6
    assert _step(replace(current, baseline_source=None), previous, v2=settings).hit is None


@pytest.mark.parametrize(
    "bad",
    [
        {"pipeline": "unknown"},
        {"v2": {"cross": "no"}},
        {"v2": {"min_samples": 61}},
        {"v2": {"price_floor_pct": 16}},
    ],
)
def test_invalid_pipeline_config(bad):
    with pytest.raises(ValueError):
        v2_settings(V2 | bad)
