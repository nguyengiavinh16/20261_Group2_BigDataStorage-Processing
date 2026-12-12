import hashlib
import json
import os
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from zipfile import ZipFile

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import iso_to_us
from detector import demo
from detector.baseline_comparison import compare_event, policies
from detector.demo import equivalence_key
from detector.historical_data import (
    MINUTE_US,
    baseline_snapshots,
    check_budget,
    convert_trade,
    event_catalog,
    label_times,
    load_historical_data,
)
from detector.offline_replay import replay_records
from detector.outputs import kafka_outputs
from detector.source import kafka_source_options

GVT = event_catalog()["GVT"]
GTO = event_catalog()["GTO"]
BUDGET = load_config("local", env={})["data_budget"]


def test_btc_trade_uses_previous_closed_minute_for_usd():
    minute = iso_to_us("2020-09-17T17:59:00Z")
    rates = {minute - MINUTE_US: 10800.0, minute: 12000.0}
    row = ["123", "0.001", "5", "0.005", str((minute + 2000) // 1000), "false", "true"]
    trade = convert_trade(row, rates, GVT) | {
        "ingest_ts_us": minute + 10_000,
        "replay_run_id": "demo",
    }
    validate(trade, "canonical_trade.v1")
    assert trade["event_id"] == "binance:GVTBTC:123"
    assert trade["event_ts_us"] == minute + 2000
    assert trade["taker_side"] == "buy"
    assert trade["quote_qty_usd"] == 54.0


def test_baseline_counts_populated_minutes_with_complete_usd_only():
    hour = iso_to_us("2020-09-15T17:00:00Z")
    trades = []
    for index, quote in enumerate((100.0, 200.0, None)):
        stamp = hour + index * MINUTE_US
        trades.append(
            {
                "event_ts_us": stamp,
                "trade_id": str(index),
                "price": 0.01,
                "qty": 100.0,
                "quote_qty": 1.0,
                "quote_qty_usd": quote,
                "taker_side": "sell",
            }
        )
    snapshots = baseline_snapshots(trades, GVT)
    assert snapshots == {
        f"baseline:GVT-BTC:{venue}:17": {
            "mean_volume_usd": 150.0,
            "std_volume_usd": 50.0,
            "n_windows": 2,
            "as_of_date": "2020-09-15",
        }
        for venue in ("binance", "ALL")
    }
    filled = baseline_snapshots(trades, GVT, include_empty=True)
    assert filled.keys() == snapshots.keys()
    for snapshot in filled.values():
        assert snapshot["n_windows"] == 59
        assert snapshot["mean_volume_usd"] == pytest.approx(300 / 59)
    assert baseline_snapshots([], GVT, include_empty=True) == {}
    with pytest.raises(ValueError, match="outside the baseline day"):
        baseline_snapshots(trades, GTO, include_empty=True)


def test_run_comparison_ignores_run_id_clock_and_uuid_and_keeps_case():
    record = {
        "case_id": "case",
        "risk_score": 1.0,
        "alert_id": "first",
        "replay_run_id": "one",
        "detected_at_ts_us": 1000,
    }
    second = record | {"alert_id": "second", "replay_run_id": "two", "detected_at_ts_us": 2000}
    assert equivalence_key([{"record": record}]) == equivalence_key([{"record": second}])
    assert equivalence_key([{"record": record}]) != equivalence_key(
        [{"record": second | {"case_id": "other"}}]
    )


def test_historical_data_respects_configured_budget(tmp_path):
    with pytest.raises(ValueError, match="local data budget"):
        load_historical_data(tmp_path, {"max_days_history": 2, "max_symbols": 10}, GVT)


def test_budget_across_events_includes_fx_pair_and_rejects_duplicate_selection():
    check_budget([GVT, GTO], BUDGET)
    with pytest.raises(ValueError, match="9 dates"):
        check_budget(list(event_catalog().values()), BUDGET)
    with pytest.raises(ValueError, match="3 symbols"):
        check_budget([GVT, GTO], BUDGET | {"max_symbols": 2})
    with pytest.raises(ValueError, match="distinct"):
        check_budget([GTO, GTO], BUDGET)


LABELS = b"""symbol,group,date,hour,exchange
GVT,CPS,2020-09-17,18:00,binance
GVT,TCG,2020-09-17,17:59,binance
GVT,CPI,2020-09-17,18:00,binance
GTO,CPI,2020-11-03,16:00,binance
"""


def test_label_selection_merges_duplicates_and_rejects_contaminated_controls():
    assert label_times(LABELS, GVT) == ["17:59", "18:00"]
    assert label_times(LABELS, GTO) == ["16:00"]
    with pytest.raises(ValueError, match="control"):
        label_times(LABELS + b"GTO,other,2020-11-02,12:00,binance\n", GTO)
    with pytest.raises(ValueError, match="expected first label"):
        label_times(LABELS, replace(GVT, hour_utc="18:00"))
    with pytest.raises(ValueError, match="changed labels"):
        label_times(LABELS + b"GTO,other,2020-11-03,19:30,binance\n", GTO)


def _archive_fixture(cache, name, lines):
    path = cache / name
    with ZipFile(path, "w") as archive:
        archive.writestr("sample.csv", "\n".join(lines))
    (cache / f"{name}.sha256").write_text(hashlib.sha256(path.read_bytes()).hexdigest())


def _write_case(cache, event):
    (cache / "pump_telegram.csv").write_bytes(LABELS)
    for day in event.days:
        t = event.center(day) // 1000
        # Both calibration windows must be in the label's UTC hour, even at hh:59.
        if day == event.baseline_day:
            t -= t % 3_600_000
        _archive_fixture(
            cache,
            f"BTCUSDT-1m-{day}.zip",
            [
                f"{t - 60000},0,0,0,10000",
                f"{t},0,0,0,11000",
            ],
        )
        lines = [
            f"{t},0.001,1,0.001,{t},false,true",
            f"{t + 1},0.001,2,0.002,{t + 60000},true,true",
        ]
        if day == event.event_day and event.base == "GVT":
            lines = [f"{i},0.001,1,0.001,{t + i},false,true" for i in range(25)]
            lines.append(f"25,0.002,1,0.002,{t + 25},false,true")
        _archive_fixture(cache, f"{event.base}BTC-trades-{day}.zip", lines)


def test_baseline_policies_isolate_history_and_ema_warmup(tmp_path):
    _write_case(tmp_path, GVT)
    data = load_historical_data(tmp_path, BUDGET, GVT, cache_only=True)
    original = deepcopy(data)
    cfg = load_config("local", env={})["detector"]
    result = compare_event(GVT, data, cfg)
    assert data == original
    assert result["windows"] == 6
    a, b, c = (result["policies"][k] for k in ("populated", "zero_fill", "ema_only"))
    assert a["detected"] and b["detected"]
    assert a["label_snapshot"]["n_windows"] == 2
    assert b["label_snapshot"]["n_windows"] == 60
    assert c["sources"] == {"none": 6}
    assert c["label_z"] is None and c["alerts_binance"] == 0
    for name, snapshots in policies(GVT, data).items():
        records = replay_records(data | {"snapshots": snapshots}, cfg, name)
        for kind, schema in [("features", "symbol_features_1m.v1"), ("alerts", "alert.v1")]:
            for row in records[kind]:
                validate(row["record"], schema)
    data["trades"][-1]["quote_qty_usd"] *= 1000
    assert policies(GVT, data) == policies(GVT, original)


@pytest.mark.integration
def test_cached_baseline_comparison():
    archive = os.getenv("CG_DETECTOR_TEST_ARCHIVE")
    if not archive:
        pytest.skip("Requires cached DET-01 archives")
    cfg = load_config("local", env={})
    for event in (GVT, GTO):
        data = load_historical_data(Path(archive), BUDGET, event, cache_only=True)
        result = compare_event(event, data, cfg["detector"])
        for policy in result["policies"].values():
            assert policy["detected"] == (event == GVT)
            assert policy["control_pumps"] == 0
            assert sum(policy["sources"].values()) == result["windows"]
        if event == GTO:
            assert result["missing_by_utc_hour"] == {1: 14, 2: 22, 8: 8, 10: 24}
            assert result["missing_cohort"]["populated"] == {"ema": 68}
            assert result["missing_cohort"]["zero_fill"] == {"snapshot": 44, "ema": 24}
            assert result["missing_cohort"]["ema_only"] == {"ema": 68}


def test_only_cached_archives_and_checksums_are_accepted(tmp_path, monkeypatch):
    monkeypatch.setattr("detector.historical_data._download", lambda *_: pytest.fail("network"))
    with pytest.raises(FileNotFoundError):
        load_historical_data(tmp_path, BUDGET, GTO, cache_only=True)
    _write_case(tmp_path, GTO)
    path = tmp_path / "GTOBTC-trades-2020-11-03.zip"
    path.write_bytes(b"bad")
    with pytest.raises(ValueError, match="Invalid cached"):
        load_historical_data(tmp_path, BUDGET, GTO, cache_only=True)
    path.unlink()
    with pytest.raises(FileNotFoundError, match="Missing cached ZIP"):
        load_historical_data(tmp_path, BUDGET, GTO, cache_only=True)


def test_offline_uses_only_prior_baseline_and_deduplicates(tmp_path):
    _write_case(tmp_path, GVT)
    data = load_historical_data(tmp_path, BUDGET, GVT, cache_only=True)
    detector = load_config("local", env={})["detector"]
    original = replay_records(data, detector, "a")
    data["trades"].append(data["trades"][-1])
    other = replay_records(data, detector, "b")
    assert len(other["alerts"]) == 2
    for kind, schema in [("features", "symbol_features_1m.v1"), ("alerts", "alert.v1")]:
        assert equivalence_key(original[kind]) == equivalence_key(other[kind])
        for row in other[kind]:
            validate(row["record"], schema)
            assert row["record"]["replay_run_id"] == "b"
    assert all(
        row["record"]["evidence"]["baseline_source"] == "snapshot" for row in other["alerts"]
    )


def test_multi_event_python_report_with_no_services(tmp_path, monkeypatch):
    for event in (GVT, GTO):
        _write_case(tmp_path, event)
    monkeypatch.setattr(demo, "_run_once", lambda *_: pytest.fail("Kafka"))
    output = tmp_path / "report.html"
    demo.main(
        [
            "--engine",
            "python",
            "--cache-dir",
            str(tmp_path),
            "--cache-only",
            "--event",
            "GVT",
            "--event",
            "gto",
            "--output",
            str(output),
        ]
    )
    payload = (
        output.read_text(encoding="utf8").split('type="application/json">')[1].split("</script>")[0]
    )
    a, b = json.loads(payload)
    assert a["smoke_pass"] and not b["smoke_pass"]
    assert a["runs"][0]["run_id"] != b["runs"][0]["run_id"]
    for report, event in [(a, GVT), (b, GTO)]:
        assert report["symbol"] == event.symbol
        assert report["parity"] is None and "offsets" not in report["runs"][0]
        assert report["baseline"]["n_windows"] == 2
        assert report["baseline"]["as_of_date"] == str(event.baseline_day)
        assert report["evaluation"]["control_pump_alerts"] == 0
        assert report["label_ts_us"] == event.center(event.event_day)
        for f in report["features"]:
            validate(f, "symbol_features_1m.v1")
        for row in report["alerts"]:
            validate(row["record"], "alert.v1")


def test_control_day_is_explicit_and_flink_runs_checked_separately(tmp_path, monkeypatch):
    event = replace(
        GTO,
        baseline_day=GTO.baseline_day - timedelta(days=1),
        control_day=GTO.control_day - timedelta(days=1),
    )
    _write_case(tmp_path, event)
    data = load_historical_data(tmp_path, BUDGET, event, cache_only=True)
    config = load_config("local", env={})

    def fake_run(config, data, speed):
        records = replay_records(data, config["detector"], str(speed))
        for row in records["features"]:
            validate(row["record"], "symbol_features_1m.v1")
        assert records["alerts"] == []
        return {"speed": speed}, records

    monkeypatch.setattr(demo, "_run_once", fake_run)
    report = demo.event_report(config, event, data, 100, "flink")
    assert report["control_ts_us"] == event.center(event.control_day)
    assert report["parity"] == {"features": True, "alerts": True}
    assert all(run["python_parity"] == report["parity"] for run in report["runs"])
    assert [r["speed"] for r in report["runs"]] == [100, 0]
    assert report["baseline"]["n_windows"] == 2


def test_replay_comparison_preserves_alert_evidence_and_duplicate_counts(tmp_path):
    _write_case(tmp_path, GVT)
    data = load_historical_data(tmp_path, BUDGET, GVT, cache_only=True)
    reference = replay_records(data, load_config("local", env={})["detector"], "offline")
    paced = deepcopy(reference)
    for row in paced["alerts"]:
        row["record"]["evidence"]["baseline_source"] = "redis"
        validate(row["record"], "alert.v1")
    fast = deepcopy(paced)
    ok = {"features": True, "alerts": True}
    assert demo.compare_replays(reference, paced, fast) == (ok, ok, ok)
    assert reference["alerts"][0]["record"]["evidence"]["baseline_source"] == "snapshot"

    fast["features"].append(fast["features"][0])
    fast["alerts"][0]["record"]["evidence"]["baseline_source"] = "ema"
    validate(fast["features"][0]["record"], "symbol_features_1m.v1")
    validate(fast["alerts"][0]["record"], "alert.v1")
    failed = {"features": False, "alerts": False}
    assert demo.compare_replays(reference, paced, fast) == (failed, ok, failed)


def test_matching_flink_runs_cannot_hide_lost_windows(tmp_path, monkeypatch):
    _write_case(tmp_path, GTO)

    def missing_window(config, data, speed):
        records = replay_records(data, config["detector"], str(speed))
        records["features"].pop()
        for row in records["features"]:
            validate(row["record"], "symbol_features_1m.v1")
        return {"run_id": str(speed)}, records

    monkeypatch.setattr(demo, "_run_once", missing_window)
    output = tmp_path / "failed.html"
    with pytest.raises(RuntimeError, match="Python/Flink mismatch.*features"):
        demo.run_demo(tmp_path, output, 100, events=[GTO], engine="flink", cache_only=True)
    assert output.is_file()


@pytest.mark.integration
def test_gvt_gto_historical_kafka_replay(tmp_path, monkeypatch):
    archive = os.getenv("CG_DETECTOR_TEST_ARCHIVE")
    bootstrap = os.getenv("CG_DETECTOR_TEST_KAFKA")
    redis_url = os.getenv("CG_DETECTOR_TEST_REDIS_URL")
    if not (archive and bootstrap and redis_url and os.getenv("CG_FLINK_JARS")):
        pytest.skip("Requires cached GVT/GTO archives, isolated Kafka, Redis and Flink JAR")
    monkeypatch.setenv("CG_KAFKA__BOOTSTRAP_SERVERS", bootstrap)
    monkeypatch.setenv("CG_REDIS__REPLAY_URL", redis_url)
    gvt, gto = demo.run_demo(
        Path(archive),
        tmp_path / "replay.html",
        36_000,  # Pace the producer but keep the integration test short.
        events=[GVT, GTO],
        engine="flink",
        cache_only=True,
    )
    assert gvt["smoke_pass"]
    config = load_config("local")
    topics = {kind: output.topic for kind, output in kafka_outputs(config, "replay").items()}
    topics["trades"] = kafka_source_options(config, "replay")["topic"]
    run_ids = set()
    for report, trades, features in [(gvt, 11340, 1962), (gto, 2712, 662)]:
        assert report["evaluation"]["control_pump_alerts"] == 0
        for run in report["runs"]:
            run_ids.add(run["run_id"])
            assert (run["trades"], run["features"]) == (trades, features)
            assert run["python_parity"] == {"features": True, "alerts": True}
            assert len(run["alert_rows"]) == run["alerts"]
            for row in run["alert_rows"]:
                validate(row["record"], "alert.v1")
                assert row["record"]["replay_run_id"] == run["run_id"]
            for kind, topic in topics.items():
                count = sum(
                    item["end_exclusive"] - item["start"]
                    for item in run["offsets"]
                    if item["topic"] == topic
                )
                assert count == run[kind]
    assert len(run_ids) == 4
