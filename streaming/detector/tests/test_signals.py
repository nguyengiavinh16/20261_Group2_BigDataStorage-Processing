import json
import os
from contextlib import closing
from dataclasses import replace
from itertools import permutations
from secrets import token_hex

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from detector.cases import advance_case, build_alert
from detector.inflow_simulation import simulation_inputs
from detector.onchain import InflowBook
from detector.signals import (
    OptionalRules,
    Signal,
    cross_venue,
    fuse,
    model_signal,
    wallet_signal,
    wash_stats,
    wash_trading,
)
from detector.venue_probe import compare

RULES = OptionalRules(
    cross_price_ratio_min=1.1,
    cross_volume_ratio_min=2,
    cross_boost=0.08,
    cross_min_trades=3,
    cross_min_volume_usd=100,
    wash_min_trades=6,
    wash_repeat_min=0.8,
    wash_min_volume_usd=1000,
    wash_max_entropy_bits=0.8,
    wash_max_range_pct=0.2,
    wash_min_alternation=0.8,
    model_score_min=0.9,
    model_boost=0.04,
)
CFG, WINDOW, TRANSFER, WALLETS, SCORED = simulation_inputs()
NOW = WINDOW.decision_ts_us
FEATURE = SCORED.feature | {"exchange": "okx", "close": 11, "volume_usd": 200}
PEER = FEATURE | {"exchange": "binance", "close": 10, "volume_usd": 100, "volume_z": None}


@pytest.mark.parametrize(
    ("name", "bad"),
    [
        ("cross_price_ratio_min", 1),
        ("cross_volume_ratio_min", float("inf")),
        ("cross_boost", True),
        ("cross_min_trades", 1.5),
        ("cross_min_volume_usd", 0),
        ("wash_min_volume_usd", float("inf")),
        ("wash_max_entropy_bits", -1),
        ("wash_max_range_pct", True),
        ("wash_min_alternation", 1.01),
        ("wash_min_trades", 2),
        ("wash_repeat_min", 0),
        ("model_score_min", float("nan")),
        ("model_boost", 1.1),
    ],
)
def test_invalid_thresholds(name, bad):
    with pytest.raises(ValueError, match=name):
        replace(RULES, **{name: bad})


@pytest.mark.parametrize(
    "bad",
    [
        {"exchange": "ALL"},
        {"exchange": "okx"},
        {"window_start_ts_us": 0},
        {"window_end_ts_us": 0},
        {"window_seconds": 300},
        {"is_complete": False},
        {"volume_usd": None},
        {"volume_usd": 0},
        {"trade_count": 0},
        {"trade_count": 1},
        {"volume_usd": 99.99},
        {"close": 0},
        {"symbol": "XYZ-USDT"},
        {"replay_run_id": "other"},
    ],
)
def test_cross_requires_matching_complete_minutes(bad):
    result = cross_venue(FEATURE, [PEER | bad], RULES)
    assert not result.eligible and result.score == 0 and not result.reasons


def test_cross_compares_both_ratios_to_one_peer_and_uses_one_boost():
    peers = [PEER | {"close": 10.1}, PEER | {"volume_usd": 101, "exchange": "kraken"}]
    miss = cross_venue(FEATURE, peers, RULES)
    assert miss.eligible and not miss.score
    result = cross_venue(FEATURE, [PEER], RULES)
    assert result.score == RULES.cross_boost
    assert result.reasons[0]["value"] == result.reasons[0]["threshold"] == 1.1
    better = PEER | {"exchange": "coinbase", "close": 9}
    other = cross_venue(FEATURE, [PEER, better], RULES)
    assert other == cross_venue(FEATURE, [better, PEER], RULES)
    assert "coinbase" in other.reasons[0]["description"]
    assert not cross_venue(FEATURE | {"exchange": "ALL"}, [PEER], RULES).eligible
    assert not cross_venue(PEER, [FEATURE], RULES).score


def test_cross_requires_a_majority_of_distinct_liquid_peers():
    neutral = PEER | {"exchange": "kraken", "close": 11}
    second = PEER | {"exchange": "coinbase", "close": 9}
    for row in ({"trade_count": 2}, {"volume_usd": 99.99}, {"is_complete": False}):
        assert not cross_venue(FEATURE | row, [PEER], RULES).eligible
    # A repeated thin-market outlier cannot outvote another exchange.
    tie = cross_venue(FEATURE, [PEER, PEER, neutral], RULES)
    assert tie.eligible and tie.score == 0
    for order in permutations((PEER, neutral, second)):
        vote = cross_venue(FEATURE, order, RULES)
        assert vote.version == "cross-v2"
        assert vote.score == RULES.cross_boost
        assert vote.reasons[0]["value"] == 1.1
        assert "2/3" in vote.reasons[0]["description"]
    for conflict in (PEER | {"close": 11}, PEER | {"is_complete": False}):
        for order in permutations((PEER, conflict)):
            assert not cross_venue(FEATURE, order, RULES).eligible


def _alternating(count):
    return [
        {"qty": 2, "event_ts_us": i * 10, "taker_side": "buy" if i % 2 else "sell"}
        for i in range(count)
    ]


def test_wash_checks_quantity_and_cadence_without_counting_simultaneous_prints():
    rows = _alternating(6)
    feature = FEATURE | {"trade_count": len(rows), "volume_usd": 1000, "low": 11, "high": 11}
    stats = wash_stats(rows)
    assert stats == wash_stats(reversed(rows))
    wash = wash_trading(feature, stats, RULES)
    assert wash.score == 1 and wash.version == "wash-v2"
    assert stats["qty_entropy_bits"] == 0 and stats["alternation"] == 1
    assert wash.reasons[0]["range_pct"] == 0
    assert not wash_trading(feature, wash_stats(rows[:-1]), RULES).eligible
    assert not wash_trading(feature | {"exchange": "ALL"}, stats, RULES).eligible
    for varied in (
        [r | {"qty": i + 1} for i, r in enumerate(rows)],
        [r | {"event_ts_us": i * i} for i, r in enumerate(rows)],
        [r | {"taker_side": "buy"} for r in rows],
        [rows[0]] * len(rows),
    ):
        signal = wash_trading(feature, wash_stats(varied), RULES)
        assert signal.eligible and signal.score == 0


def test_wash_rejects_sparse_unknown_and_volatile_markets():
    rows = _alternating(10)
    feature = FEATURE | {"trade_count": len(rows), "volume_usd": 1000, "high": 100, "low": 100}
    stats = wash_stats(rows)
    for updates in (
        {"volume_usd": None},
        {"volume_usd": 999.99},
        {"is_complete": False},
        {"low": 0},
        {"window_seconds": 300},
    ):
        assert not wash_trading(feature | updates, stats, RULES).eligible
    unknown = wash_stats([row | {"taker_side": "unknown"} for row in rows])
    assert not wash_trading(feature, unknown, RULES).eligible
    hole = wash_stats(rows[:3] + [rows[3] | {"taker_side": "unknown"}] + rows[4:])
    assert hole["alternation"] == pytest.approx(7 / 9)
    assert wash_trading(feature, hole, RULES).score == 0
    assert wash_trading(feature | {"high": 102}, stats, RULES).score == 0
    # Modal size share remains 80% in both series. The tail with two distinct
    # sizes raises Shannon entropy above the configured bound.
    two = wash_stats(rows[:8] + [row | {"qty": 3} for row in rows[8:]])
    three = wash_stats(rows[:8] + [rows[8] | {"qty": 3}, rows[9] | {"qty": 4}])
    assert two["qty_entropy_bits"] == pytest.approx(0.7219280948873623)
    assert three["qty_entropy_bits"] == pytest.approx(0.9219280948873623)
    assert wash_trading(feature, two, RULES).score == 0.8
    assert wash_trading(feature, three, RULES).score == 0


def test_model_refuses_missing_versions_and_invalid_scores():
    for value in (None, True, float("nan"), -1, 1.001):
        assert not model_signal(FEATURE, value, "test/1", RULES).eligible
    assert not model_signal(FEATURE, 1, " ", RULES).eligible
    below = model_signal(FEATURE, 0.89, "test/1", RULES)
    assert below.eligible and not below.score and below.model_version is None


def test_venue_probe_runs_configured_rules_on_full_canonical_windows():
    report = compare(load_config("local", env={})["detector"])
    for scenario in ("two_venues", "majority"):
        row = report[scenario]
        assert row["alerts"] == 1 and row["risk"] - row["control_risk"] == pytest.approx(0.05)
    assert report["thin_peer"]["signals"]["cross"] is None
    assert report["minority"]["signals"]["cross"] == 0
    for scenario in ("thin_peer", "minority"):
        assert report[scenario]["risk"] == report[scenario]["control_risk"]
    for scenario in ("alternating", "directional", "round_trip"):
        assert report[scenario]["alerts"] == 0
        assert report[scenario]["signals"]["wash"] == (1 if scenario == "alternating" else 0)


def test_fusion_keeps_case_severity_and_reason_codes_consistent_for_okx():
    scored = replace(SCORED, feature=FEATURE)
    validate(FEATURE, "symbol_features_1m.v1")
    progress, hit = advance_case(None, scored, CFG["pump_rule"], CFG["dump_rule"], gap_us=0)
    primary = Signal.from_hit(FEATURE, hit)
    assert fuse(primary, []) is primary
    book = InflowBook(WINDOW)
    wallets = WALLETS | {f"exchange_wallet:{TRANSFER['to_address']}": "okx"}
    for _ in range(2):
        book.observe((TRANSFER["token_address"], TRANSFER), wallets.get)
    joined = book.attach(scored)
    wallet = wallet_signal(joined, NOW)
    assert not wallet_signal(joined, NOW - 1).eligible
    assert not wallet_signal(book.attach(SCORED), NOW).eligible
    assert not wallet_signal(
        replace(joined, feature=FEATURE | {"replay_run_id": "r"}), NOW
    ).eligible
    assert fuse(primary, [wallet, wallet]).score == 0.91

    model = model_signal(FEATURE, RULES.model_score_min, "fixture/1", RULES)
    cross = cross_venue(FEATURE, [PEER], RULES)
    wash = wash_trading(
        FEATURE | {"trade_count": 6, "volume_usd": 1000, "low": 11, "high": 11},
        wash_stats(_alternating(6)),
        RULES,
    )
    assert wash.score and fuse(primary, [wash]) is primary
    other_run = replace(model, key=replace(model.key, mode="replay", replay_run_id="r"))
    assert fuse(primary, [other_run]) is primary
    assert fuse(primary, [model, replace(model, score=0.02)]) is primary
    dump = Signal.from_hit(FEATURE, replace(hit, alert_type="DUMP_PHASE"))
    assert fuse(dump, [wallet, model, cross]) is dump
    combined = fuse(primary, [model, cross, wallet])
    for order in permutations((wallet, cross, model, wash)):
        assert fuse(primary, [*order, *order]) == combined
        assert fuse(combined, order) == combined

    final = replace(
        hit,
        risk_score=combined.score,
        rule_version=combined.version,
        reasons=list(combined.reasons),
    )
    alert = build_alert(final, FEATURE, progress.case.case_id, combined.model_version, NOW)
    validate(alert, "alert.v1")
    assert (alert["risk_score"], alert["severity"], alert["model_version"]) == (
        1,
        "critical",
        "fixture/1",
    )
    assert alert["case_id"] == f"ABC-USDT:okx:{FEATURE['window_start_ts_us']}"
    assert alert["evidence"]["baseline_source"] == "redis"
    assert [r["code"] for r in alert["reasons"][len(hit.reasons) :]] == [
        "CROSS_VENUE_DIVERGENCE",
        "MODEL_SCORE_HIGH",
        "RISKY_INFLOW_TO_EXCHANGE",
    ]


@pytest.mark.integration
def test_okx_wallet_retraction_after_redis_mapping_change():
    url = os.getenv("CG_DETECTOR_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set CG_DETECTOR_TEST_REDIS_URL to a disposable Redis instance")
    redis = pytest.importorskip("redis")
    sender, destination = "0x" + token_hex(20), "0x" + token_hex(20)
    transfer = TRANSFER | {"from_address": sender, "to_address": destination}
    wallet = json.loads(WALLETS[f"wallet_risk:{TRANSFER['from_address']}"]) | {"address": sender}
    validate(transfer, "onchain_transfer.v1")
    validate(wallet, "wallet_risk.v1")
    key = f"exchange_wallet:{destination}"
    scored = replace(SCORED, feature=FEATURE)
    book = InflowBook(WINDOW)
    with closing(redis.Redis.from_url(url)) as client:
        assert client.set(key, "okx", nx=True, ex=60)
        assert client.set(f"wallet_risk:{sender}", json.dumps(wallet), nx=True, ex=60)
        for _ in range(2):
            book.observe((transfer["token_address"], transfer), client.get)
        snapshot = book.attach(scored)
        assert wallet_signal(snapshot, NOW).reasons[0]["value"] == transfer["amount_usd"]
        assert client.set(key, "binance", xx=True, ex=60)
        cancel = transfer | {"status": "retracted", "amount_usd": None}
        validate(cancel, "onchain_transfer.v1")
        book.observe((cancel["token_address"], cancel), client.get)
        assert book.totals == {"okx": 0}
        assert not wallet_signal(book.attach(scored), NOW).eligible
        assert wallet_signal(snapshot, NOW).eligible
