"""Packaged regression and holdout checks. Never download in a test."""

import json
import os
from pathlib import Path

import pytest

from cryptoguard_common.config import load_config
from detector.demo import _run_once, equivalence_key
from detector.historical_data import check_budget, event_catalog, load_historical_data
from detector.offline_replay import replay_records
from detector.v2_evaluation import compare


@pytest.mark.integration
@pytest.mark.parametrize("holdout", [False, True], ids=["regression", "holdout"])
def test_frozen_evaluation(holdout):
    cache = os.getenv("CG_DETECTOR_TEST_HOLDOUT" if holdout else "CG_DETECTOR_TEST_ARCHIVE")
    if not cache:
        pytest.skip("Set the corresponding archive directory")
    result = compare(Path(cache), load_config("local", env={}), holdout=holdout)
    trials = result["trials"]
    assert trials["primary"]["events"] == trials["A-10"]["events"]
    assert trials["combined"]["control_pumps"] == 0
    assert trials["E-10"]["detected_events"] == (1 if holdout else 2)
    assert trials["combined"]["detected_events"] == (0 if holdout else 1)
    assert all(x["features"] == x["eligible_z"] for x in result["inputs"].values())
    if holdout:
        assert result["inputs"]["DNT-BTC"]["features"] == 1026
    else:
        assert result["inputs"]["GTO-BTC"]["negative_missing_usd"] == 662
    print(result["scope"], trials["combined"])


@pytest.mark.integration
def test_v2_flink_replays(monkeypatch):
    archive = os.getenv("CG_DETECTOR_TEST_ARCHIVE")
    kafka = os.getenv("CG_DETECTOR_TEST_KAFKA")
    redis = os.getenv("CG_DETECTOR_TEST_REDIS_URL")
    if not (archive and kafka and redis and os.getenv("CG_FLINK_JARS")):
        pytest.skip("Needs local archives, a disposable broker and Redis, and Flink Kafka JAR")
    monkeypatch.setenv("CG_DETECTOR__PIPELINE", "v2")
    monkeypatch.setenv("CG_DETECTOR__V2__CROSS", "true")
    monkeypatch.setenv("CG_DETECTOR__V2__WASH", "true")
    monkeypatch.setenv("CG_KAFKA__BOOTSTRAP_SERVERS", kafka)
    monkeypatch.setenv("CG_REDIS__REPLAY_URL", redis)
    config = load_config("local")
    catalog = event_catalog()
    check_budget([catalog["GVT"], catalog["GTO"]], config["data_budget"])
    seen, ids, gvt_cases = set(), set(), []
    for name in ("GVT-1", "GTO-1", "GVT-2"):
        event = catalog[name[:3]]
        data = load_historical_data(Path(archive), config["data_budget"], event, cache_only=True)
        expected = replay_records(data, config["detector"], "reference")
        summary, actual = _run_once(config, data, speed=0)
        summary.pop("alert_rows")
        print(name, json.dumps(summary), flush=True)
        assert summary["run_id"] not in seen
        seen.add(summary["run_id"])
        for kind in ("features", "alerts"):
            assert equivalence_key(expected[kind], offline=True) == equivalence_key(actual[kind])
            assert all(m["record"]["replay_run_id"] == summary["run_id"] for m in actual[kind])
        if event.base == "GVT":
            assert (summary["features"], summary["alerts"]) == (1962, 4)
            gvt_cases.append({m["record"]["case_id"] for m in actual["alerts"]})
        else:
            assert (summary["features"], summary["alerts"]) == (662, 0)
        ids.update(m["record"]["alert_id"] for m in actual["alerts"])
        exports = os.getenv("CG_DETECTOR_TEST_R5_EXPORTS")
        if exports:
            (Path(exports) / f"{name}.json").write_text(json.dumps(actual), encoding="utf-8")
    assert len(ids) == 8 and gvt_cases[0] == gvt_cases[1] and len(gvt_cases[0]) == 2
