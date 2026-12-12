"""Opt-in DET-02 integration against R4's unmodified BAT-05 Spark job."""

import json
import os
from contextlib import closing
from pathlib import Path

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.timeutil import now_us
from detector.demo import _read, _run_once
from detector.historical_data import check_budget, event_catalog, load_historical_data
from detector.parity import SCORED, compare_features
from detector.source import kafka_source_options


def _baseline_rows(snapshots):
    rows = []
    for key, snapshot in snapshots.items():
        _, symbol, exchange, hour = key.split(":")
        rows.append(snapshot | {"symbol": symbol, "exchange": exchange, "hour_of_day": int(hour)})
    return rows


def _controlled_snapshots(data, event):
    # Supply a known prior-day fixture only for hours where DET-01 falls back to EMA.
    # Keep this out of the detector config, original data and evaluation metrics.
    snapshots = data["snapshots"].copy()
    for exchange in ("binance", "ALL"):
        prefix = f"baseline:{event.symbol}:{exchange}:"
        fixture = snapshots[f"{prefix}0"]
        for hour in range(24):
            snapshots.setdefault(f"{prefix}{hour}", fixture)
    return snapshots


def _capture(config, data):
    from confluent_kafka import Consumer

    run, records = _run_once(config, data, 0)
    topic = kafka_source_options(config, "replay")["topic"]
    spans = [span for span in run["offsets"] if span["topic"] == topic]
    start = {(topic, s["partition"]): s["start"] for s in spans}
    end = {(topic, s["partition"]): s["end_exclusive"] for s in spans}
    settings = {
        "bootstrap.servers": config["kafka"]["bootstrap_servers"],
        "group.id": f"parity-{run['run_id']}",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    }
    with closing(Consumer(settings)) as reader:
        inputs = _read(reader, start, end, run["run_id"], {topic: ("canonical_trade.v1", "symbol")})
    actual = {item["record"]["event_id"]: item["record"] for item in inputs[topic]}
    expected = {trade["event_id"]: trade for trade in data["trades"]}
    assert len(actual) == len(inputs[topic]) == len(expected) == run["trades"]
    assert actual.keys() == expected.keys()
    for key, trade in expected.items():
        assert {name: actual[key][name] for name in trade} == trade
    return run, records["features"]


def _compare(spark, job, spark_schema, event, data, capture):
    run, messages = capture
    trades = spark.createDataFrame(data["trades"], spark_schema(job.TRADE_COLUMNS, extra=()))
    baselines = _baseline_rows(data["snapshots"])
    by_day = {str(day): baselines for day in (event.control_day, event.event_day)}
    features = job.features_df(trades, now_us(), baselines=by_day)
    gold = [row.asDict() for row in features.collect()]
    result = compare_features(messages, gold, run_id=run["run_id"])
    result["offsets"] = run["offsets"]
    print(event.symbol, json.dumps(result, allow_nan=False), flush=True)

    # A count alone could mask a regression in a different window. Check the exact
    # missing slots, then require full equality everywhere a snapshot is available.
    def has_snapshot(row):
        hour = job.gold.hour_of_day(row["window_start_ts_us"])
        return (
            job.gold.redis_baseline_key(row["symbol"], row["exchange"], hour) in data["snapshots"]
        )

    if not result["full_match"]:
        known = [msg for msg in messages if has_snapshot(msg["record"])]
        known_gold = [row for row in gold if has_snapshot(row)]
        assert compare_features(known, known_gold, run_id=run["run_id"])["full_match"]
        for row in gold:
            if not has_snapshot(row):
                assert all(row[field] is None for field in SCORED)
        for msg in messages:
            if not has_snapshot(msg["record"]):
                assert all(msg["record"][field] is not None for field in SCORED)
    return result


@pytest.mark.integration
def test_historical_flink_vs_spark(monkeypatch, tmp_path):
    archive = os.getenv("CG_DETECTOR_TEST_ARCHIVE")
    kafka = os.getenv("CG_DETECTOR_TEST_KAFKA")
    redis = os.getenv("CG_DETECTOR_TEST_REDIS_URL")
    fixture_redis = os.getenv("CG_DETECTOR_TEST_FIXTURE_REDIS_URL")
    if not (archive and kafka and redis and fixture_redis and os.getenv("CG_FLINK_JARS")):
        pytest.skip("Requires local GVT/GTO archives, disposable Kafka, Redis and Flink JAR")
    assert redis != fixture_redis, "Keep the controlled snapshots separate from DET-01"
    pytest.importorskip("pyspark")
    job = pytest.importorskip("cg_batch.jobs.gold_symbol_features")
    if not hasattr(job, "features_df"):
        pytest.skip("Include R4 BAT-05 batch/src on PYTHONPATH")
    from pyspark.sql import SparkSession

    from cg_batch.spark_io import spark_schema

    monkeypatch.setenv("CG_KAFKA__BOOTSTRAP_SERVERS", kafka)
    monkeypatch.setenv("CG_REDIS__REPLAY_URL", redis)
    config = load_config("local")
    budget = config["data_budget"]
    catalog = event_catalog()
    events = [catalog["GVT"], catalog["GTO"]]
    check_budget(events, budget)
    # Avoid two JVMs competing for memory on a laptop. Run bounded Flink first.
    captures = []
    for event in events:
        data = load_historical_data(Path(archive), budget, event, cache_only=True)
        captures.append((event, data, _capture(config, data)))
    event, data, _ = captures[1]
    controlled = data | {"snapshots": _controlled_snapshots(data, event)}
    monkeypatch.setenv("CG_REDIS__REPLAY_URL", fixture_redis)
    captures.append((event, controlled, _capture(load_config("local"), controlled)))

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("DET-02")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.warehouse.dir", str(tmp_path / "warehouse"))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        gvt, gto, filled = [_compare(spark, job, spark_schema, *inputs) for inputs in captures]
    finally:
        spark.stop()
    assert gvt["windows"] == 1962 and gvt["full_match"], gvt
    assert gto["windows"] == 662 and gto["raw_match"], gto
    # Four sparse GTO hours have no snapshot. Gold leaves both fields null.
    assert gto["field_errors"] == dict.fromkeys(SCORED, 68), gto
    assert filled["windows"] == 662 and filled["full_match"], filled
