import json
import os
from contextlib import closing
from pathlib import Path

import pytest
import yaml

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from detector.job import main
from detector.multibranch import v2_settings
from detector.outputs import kafka_outputs
from detector.source import (
    baseline_redis_url,
    kafka_source_options,
    kafka_trade_source,
    transfer_options,
)


def test_only_opted_in_live_v2_can_read_eth():
    config = load_config("local", env={})
    live = kafka_source_options(config, "live")
    live["properties.commit.offsets.on.checkpoint"] = "false"
    assert transfer_options(live, "live", enabled=False) is None
    assert transfer_options(live, "replay", enabled=True) is None
    eth = transfer_options(live, "live", enabled=True)
    assert eth["topic"] == "canonical.onchain_transfers.v1"
    assert eth["properties.group.id"] != live["properties.group.id"]
    assert eth["properties.commit.offsets.on.checkpoint"] == "false"
    cfg = config["detector"] | {"pipeline": "v2"}
    assert not v2_settings(cfg).inflow.enabled
    active = v2_settings(cfg | {"v2": {"wallet": True, "inflow": {"threshold_usd": 25}}})
    assert active.inflow.enabled and active.inflow.threshold_usd == 25
    with pytest.raises(ValueError):
        v2_settings(cfg | {"v2": {"wallet": True, "inflow": {"min_risk": -1}}})
    with pytest.raises(ValueError):
        v2_settings(cfg | {"v2": {"inflow": {"enabled": True}}})


def test_modes_use_separate_topics_groups_and_offsets():
    config = load_config("local", env={"CG_KAFKA__BOOTSTRAP_SERVERS": "broker.test:9092"})
    live = kafka_source_options(config, "live")
    replay = kafka_source_options(config, "replay")

    assert live["topic"] == "canonical.trades.v1"
    assert replay["topic"] == "replay.canonical.trades.v1"
    assert live["properties.group.id"] != replay["properties.group.id"]
    assert live["scan.startup.mode"] == "group-offsets"
    assert live["properties.auto.offset.reset"] == "earliest"
    assert "scan.bounded.mode" not in live
    assert replay["scan.startup.mode"] == "earliest-offset"
    assert replay["scan.bounded.mode"] == "latest-offset"
    assert replay["properties.commit.offsets.on.checkpoint"] == "false"
    for options in (live, replay):
        assert options["properties.bootstrap.servers"] == "broker.test:9092"
        assert options["properties.enable.auto.commit"] == "false"
        assert options["key.format"] == options["value.format"] == "raw"
        assert options["value.fields-include"] == "EXCEPT_KEY"


def test_local_deployments_keep_separate_state_and_replay_selector():
    directory = Path(__file__).resolve().parents[2] / "k8s"
    flink = load_config("local", env={})["flink"]
    storage = {}
    for mode, suffix in (("live", ""), ("replay", "-replay")):
        path = directory / f"detector{suffix}.flinkdeployment.yaml"
        deployment = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert deployment["metadata"]["name"] == f"cg-detector{suffix}"
        spec = deployment["spec"]
        args = spec["job"]["args"]
        assert args[args.index("--mode") + 1] == mode
        assert spec["job"]["parallelism"] == flink["parallelism"]
        settings = spec["flinkConfiguration"]
        assert (
            settings["execution.checkpointing.interval"]
            == f"{flink['checkpoint_interval_seconds']}s"
        )
        assert settings["metrics.reporter.prom.factory.class"]
        storage[mode] = {
            settings[name].rstrip("/")
            for name in (
                "state.checkpoints.dir",
                "state.savepoints.dir",
                "high-availability.storageDir",
            )
        }
        container = spec["podTemplate"]["spec"]["containers"][0]
        env = {item["name"]: item for item in container["env"]}
        if mode == "replay":
            assert env["CG_REPLAY_RUN_ID"]["valueFrom"]["configMapKeyRef"]["key"] == "run-id"
        else:
            assert "CG_REPLAY_RUN_ID" not in env
    assert storage["live"].isdisjoint(storage["replay"])


def test_unknown_replay_topic_fails_before_connecting():
    config = load_config("local", env={"CG_REPLAY__TOPIC_PREFIX": "unknown."})
    with pytest.raises(KeyError, match=r"unknown\.canonical\.trades\.v1"):
        kafka_source_options(config, "replay")


@pytest.mark.parametrize("prefix", ["", "  ", None])
def test_empty_replay_prefix_cannot_route_to_live(prefix):
    cfg = load_config("local", env={})
    cfg["replay"]["topic_prefix"] = prefix
    for resolver in (kafka_source_options, kafka_outputs):
        with pytest.raises(ValueError, match="replay.topic_prefix"):
            resolver(cfg, "replay")


def test_baseline_store_selection_is_mode_specific():
    cfg = {"redis": {"url": "redis://local/0", "replay_url": "redis://local/1"}}
    assert baseline_redis_url(cfg, "live") == "redis://local/0"
    assert baseline_redis_url(cfg, "replay") == "redis://local/1"
    del cfg["redis"]["replay_url"]
    assert baseline_redis_url(cfg, "replay") == "redis://local/0"


def test_blank_replay_store_never_falls_back_to_live(monkeypatch, capsys):
    monkeypatch.setenv("CG_REDIS__REPLAY_URL", "")
    with pytest.raises(SystemExit, match="2"):
        main(["--mode", "replay"])
    assert "redis.replay_url" in capsys.readouterr().err


def test_invalid_mode_rejected_at_cli(capsys):
    with pytest.raises(SystemExit) as exc:
        main(["--mode", "unknown"])
    assert exc.value.code == 2
    assert "invalid choice" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("mode", "run_id"),
    [("live", "another-run"), ("replay", " "), ("replay", "x" * 65)],
)
def test_invalid_replay_selection_rejected_before_flink(mode, run_id, monkeypatch, capsys):
    monkeypatch.setenv("CG_REPLAY_RUN_ID", run_id)
    with pytest.raises(SystemExit, match="2"):
        main(["--mode", mode])
    assert "--replay-run-id" in capsys.readouterr().err


@pytest.mark.integration
def test_replay_source_preserves_raw_bytes_and_kafka_coordinates():
    bootstrap = os.getenv("CG_DETECTOR_TEST_KAFKA")
    jar = os.getenv("CG_FLINK_JARS")
    if not bootstrap or not jar:
        pytest.skip("Set CG_DETECTOR_TEST_KAFKA and CG_FLINK_JARS for a disposable Kafka broker")
    kafka = pytest.importorskip("confluent_kafka")
    pytest.importorskip("pyflink")
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment

    config = load_config("local", env={"CG_KAFKA__BOOTSTRAP_SERVERS": bootstrap})
    options = kafka_source_options(config, "replay")
    input_topic = options["topic"]
    path = Path(__file__).with_name("fixtures") / "pump_dump_trades.jsonl"
    payload = path.read_bytes().splitlines()[-3]  # Event time is at the minute boundary minus 1 µs.
    trade = json.loads(payload)
    validate(trade, "canonical_trade.v1")
    expected = {}
    errors = []

    def delivery(error, message):
        if error:
            errors.append(error)
        else:
            expected[message.partition(), message.offset()] = (message.key(), message.value())

    producer = kafka.Producer({"bootstrap.servers": bootstrap})
    producer.produce(input_topic, key=trade["symbol"].encode(), value=payload, on_delivery=delivery)
    producer.produce(input_topic, value=b"\xff\x00", on_delivery=delivery)
    producer.produce(input_topic, key=b"", value=None, on_delivery=delivery)
    assert producer.flush(10) == 0
    assert not errors
    assert len(expected) == 3

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    env.add_jars(*jar.split(";"))
    records = kafka_trade_source(StreamTableEnvironment.create(env), options)
    actual = {}
    # Collect through a Python operator like the downstream validator. PyFlink's
    # direct collection of Java rows fails on nullable byte arrays in 1.20.
    with closing(records.map(lambda row: row).execute_and_collect()) as reader:
        for row in reader:
            coordinates = row.source_partition, row.source_offset
            if coordinates in expected:
                assert row.source_topic == input_topic
                actual[coordinates] = row.record_key, row.record_value

    assert actual == expected
