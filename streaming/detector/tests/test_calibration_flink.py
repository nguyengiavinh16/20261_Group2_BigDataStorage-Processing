"""Opt-in DET-05 parity checks on isolated replay topics and cached archives."""

import json
import os
from pathlib import Path

import pytest

from cryptoguard_common.config import load_config
from detector.demo import _run_once, equivalence_key
from detector.historical_data import check_budget, event_catalog, load_historical_data
from detector.offline_replay import replay_records
from detector.outputs import kafka_outputs
from detector.source import kafka_source_options


@pytest.mark.integration
@pytest.mark.parametrize("trial", ["E-5", "E-10", "A-10"])
def test_calibration_flink_parity(monkeypatch, trial):
    archive = os.getenv("CG_DETECTOR_TEST_ARCHIVE")
    bootstrap = os.getenv("CG_DETECTOR_TEST_KAFKA")
    redis_url = os.getenv("CG_DETECTOR_TEST_REDIS_URL")
    if not (archive and bootstrap and redis_url and os.getenv("CG_FLINK_JARS")):
        pytest.skip("Requires cached GVT/GTO archives, isolated Kafka, Redis and Flink JAR")

    from detector.rule_calibration import trial_configs

    monkeypatch.setenv("CG_KAFKA__BOOTSTRAP_SERVERS", bootstrap)
    monkeypatch.setenv("CG_REDIS__REPLAY_URL", redis_url)
    detector = trial_configs(load_config("local")["detector"])[trial]
    # The Flink subprocess reloads the local profile, including these per-run overrides.
    for rule in ("pump_rule", "dump_rule"):
        for key, value in detector[rule].items():
            monkeypatch.setenv(
                f"CG_DETECTOR__{rule.upper()}__{key.upper()}", json.dumps(value, allow_nan=False)
            )
    config = load_config("local")
    assert config["detector"] == detector
    topics = {kind: output.topic for kind, output in kafka_outputs(config, "replay").items()}
    topics["trades"] = kafka_source_options(config, "replay")["topic"]
    catalog = event_catalog()
    events = [catalog["GVT"], catalog["GTO"]]
    budget = config["data_budget"]
    check_budget(events, budget)
    run_ids = set()
    for event in events:
        data = load_historical_data(Path(archive), budget, event, cache_only=True)
        expected = replay_records(data, detector, f"det05-{trial}-{event.base}")
        # _run_once validates schemas and Kafka keys as it reads the output partitions.
        summary, actual = _run_once(config, data, speed=0)
        parity = {
            kind: equivalence_key(expected[kind], offline=True) == equivalence_key(actual[kind])
            for kind in ("features", "alerts")
        }
        result = {"trial": trial, "symbol": event.symbol, **summary, "parity": parity}
        print(
            "DET05_RESULT " + json.dumps(result, allow_nan=False, separators=(",", ":")), flush=True
        )

        assert summary["run_id"] not in run_ids
        run_ids.add(summary["run_id"])
        assert summary["trades"] == len(data["trades"])
        assert summary["features"] > 0
        assert summary["alert_rows"] == actual["alerts"]
        for kind, topic in topics.items():
            delta = sum(
                item["end_exclusive"] - item["start"]
                for item in summary["offsets"]
                if item["topic"] == topic
            )
            assert delta == summary[kind], (trial, event.symbol, topic)
        for kind, rows in actual.items():
            assert summary[kind] == len(rows)
            for row in rows:
                assert row["record"]["replay_run_id"] == summary["run_id"]
                assert row["record"]["symbol"] == event.symbol
        assert all(parity.values()), (trial, event.symbol, parity)
