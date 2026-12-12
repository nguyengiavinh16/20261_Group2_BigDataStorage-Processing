"""DET-05 trial isolation, event matching and cached replay regression."""

import json
import os
from copy import deepcopy
from pathlib import Path

import pytest

from cg_ml.evaluation.metrics import PumpEvent
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.timeutil import us_to_iso
from detector import rule_calibration
from detector.baseline import ScoredFeature
from detector.historical_data import MINUTE_US
from detector.offline_replay import replay_alerts
from detector.rule_calibration import compare_thresholds, score_trial, trial_configs

CONFIG = load_config("local", env={})
DETECTOR = CONFIG["detector"]
SAMPLE = json.loads(
    (contracts_dir() / "samples" / "symbol_features_1m.valid.jsonl").read_text().splitlines()[0]
)
LABEL = PumpEvent("example", SAMPLE["symbol"], SAMPLE["exchange"], SAMPLE["window_start_ts_us"])
CONTROLS = {LABEL.symbol: us_to_iso(LABEL.start_ts_us - 1440 * MINUTE_US)[:10]}


def _window(minute, price=5, venue="binance"):
    start = LABEL.start_ts_us + minute * MINUTE_US
    feature = SAMPLE | {
        "window_start_ts_us": start,
        "window_end_ts_us": start + MINUTE_US,
        "price_change_pct": price,
        "taker_buy_ratio": 0.70,
        "exchange": venue,
    }
    validate(feature, "symbol_features_1m.v1")
    return ScoredFeature(feature, "redis", "hit")


def test_threshold_grid_isolates_each_rule_and_keeps_profile():
    before = deepcopy(DETECTOR)
    trials = trial_configs(DETECTOR)
    assert trials["A-10"] == before
    pumps = {"A": (15, 0.75), "B": (10, 0.75), "C": (5, 0.75), "D": (15, 0.70), "E": (5, 0.70)}
    assert len(trials) == 15
    for name, (price, ratio) in pumps.items():
        for limit in (-5, -10, -15):
            trial = trials[f"{name}{limit}"]
            assert trial["pump_rule"] == before["pump_rule"] | {
                "price_change_pct_min": price,
                "taker_buy_ratio_min": ratio,
                "version": "pump-v1" if name == "A" else f"pump-v1-det05-{name}",
            }
            assert trial["dump_rule"] == {
                "price_change_pct_max": limit,
                "version": "dump-v1" if limit == -10 else f"dump-v1-det05{limit}",
            }
    trials["A-10"]["pump_rule"]["min_trades"] = 0
    trials["E-5"]["dump_rule"]["price_change_pct_max"] = 0
    assert trials["A-5"]["pump_rule"] == before["pump_rule"]
    assert trials["A-5"]["dump_rule"]["price_change_pct_max"] == -5
    assert before == DETECTOR


@pytest.mark.parametrize(
    "change,limit,error",
    [
        ("price_change_pct_min: 10, taker_buy_ratio_min: 0.7", -5, "exactly one"),
        ("price_change_pct_min: 15", -5, "exactly one"),
        ("min_trades: 2", -5, "exactly one"),
        ("taker_buy_ratio_min: 1.1", -5, "invalid pump"),
        ("price_change_pct_min: 0", -5, "invalid pump"),
        ("price_change_pct_min: 5", 0, "negative"),
        ("price_change_pct_min: 5", -10, "distinct"),
    ],
)
def test_invalid_plan_does_not_produce_a_comparison(monkeypatch, tmp_path, change, limit, error):
    path = tmp_path / "thresholds.yaml"
    path.write_text(f"pump:\n  B: {{parent: A, {change}}}\ndump_alternatives_pct: [{limit}]\n")
    monkeypatch.setattr(rule_calibration, "TRIALS", path)
    with pytest.raises(ValueError, match=error):
        trial_configs(DETECTOR)


def test_each_trial_starts_with_no_open_case():
    trials = trial_configs(DETECTOR)
    rows = [_window(0), _window(17, -5.1)]
    before = deepcopy(rows)
    pump, dump = replay_alerts(rows, trials["E-5"])
    for alert in (pump, dump):
        validate(alert, "alert.v1")
    assert pump["case_id"] == dump["case_id"]
    assert replay_alerts(rows[1:], trials["E-5"]) == []
    assert replay_alerts(rows, trials["A-5"]) == []
    assert [a["alert_type"] for a in replay_alerts(rows, trials["E-10"])] == ["PUMP_SUSPECTED"]
    assert rows == before
    missed = score_trial([dump], [LABEL], CONTROLS)
    assert (missed["dumps"], missed["pumps"], missed["recall"]) == (1, 0, 0)
    assert missed["precision"] is None and missed["median_delay_s"] is None


def test_event_match_edges_and_control_pumps_exclude_all():
    windows = [_window(m) for m in (-1440, -11, -10, 30, 31)] + [_window(0, venue="ALL")]
    alerts = replay_alerts(windows, trial_configs(DETECTOR)["E-5"])
    assert len(alerts) == 6
    for alert in alerts:
        validate(alert, "alert.v1")
    scored = score_trial(alerts, [LABEL], CONTROLS)
    assert scored["pumps"] == 5
    assert scored["precision"] == 2 / 5
    assert scored["control_pumps"] == 1
    assert scored["detected_events"] == scored["n_events"] == 1
    assert scored["median_delay_s"] == 0
    assert score_trial([alerts[-1]], [LABEL], CONTROLS)["detected_events"] == 0


@pytest.mark.integration
def test_cached_rule_calibration():
    archive = os.getenv("CG_DETECTOR_TEST_ARCHIVE")
    if not archive:
        pytest.skip("Requires cached DET-01 archives")
    report = compare_thresholds(Path(archive), CONFIG)
    assert sum(i["replayed_trades"] for i in report["inputs"].values()) == 14052
    assert sum(i["features"] for i in report["inputs"].values()) == 2624
    assert report["inputs"]["GVT-BTC"]["announcements_utc"] == ["17:59", "18:00"]
    assert report["inputs"]["GTO-BTC"]["baseline_sources"] == {"snapshot": 594, "ema": 68}
    for name, trial in report["trials"].items():
        hits = 2 if name.startswith("E") else 1
        assert trial["n_events"] == 2
        assert trial["pumps"] == trial["detected_events"] == hits
        assert trial["dumps"] == (2 if name == "E-5" else 1)
        assert trial["recall"] == hits / 2 and trial["precision"] == 1
        assert trial["median_delay_s"] == 60 and trial["control_pumps"] == 0
        for symbol, minute in (("GVT-BTC", 1), ("GTO-BTC", 17)):
            event = trial["events"][symbol]
            detected = symbol == "GVT-BTC" or hits == 2
            assert event["delay_s"] == (60 if detected else None)
            if not detected:
                assert event["alerts"] == []
                continue
            pump, *dumps = event["alerts"]
            assert pump["type"] == "PUMP_SUSPECTED" and pump["minutes_from_label"] == 0
            assert pump["rule"] == trial["pump_rule"]["version"]
            if symbol == "GTO-BTC":
                assert pump["risk"] == 0.836
            if symbol == "GVT-BTC" or name == "E-5":
                (dump,) = dumps
                assert dump["minutes_from_label"] == minute
                assert dump["case_id"] == pump["case_id"]
                assert dump["rule"] == trial["dump_rule"]["version"]
            else:
                assert not dumps
