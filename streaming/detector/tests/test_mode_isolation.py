"""DET-07 end-to-end isolation. Only run against disposable local Kafka and Redis."""

import json
import os
from collections import Counter, defaultdict
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic, validate
from cryptoguard_common.timeutil import US_PER_SECOND, floor_to_window, now_us, us_to_iso
from detector.demo import topic_offsets
from detector.job import main
from detector.metrics import live_alert_latency_ms
from detector.outputs import kafka_outputs
from detector.source import kafka_source_options

FIXTURES = Path(__file__).with_name("fixtures")
MEANS = {"replay": {"ALL": 1200, "binance": 1000}, "live": {"ALL": 1100, "binance": 900}}


def _fixture(name):
    path = FIXTURES / f"pump_dump_{name}.jsonl"
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def _seed(redis, url, mode, shift):
    first = _fixture("features")[0]["window_start_ts_us"] + shift
    hours = {us_to_iso(first + m * 60 * US_PER_SECOND)[11:13] for m in range(3)}
    with closing(redis.Redis.from_url(url)) as client:
        for venue, mean in MEANS[mode].items():
            snapshot = json.dumps(
                {
                    "as_of_date": us_to_iso(first - 86400 * US_PER_SECOND)[:10],
                    "mean_volume_usd": mean,
                    "std_volume_usd": 200,
                    "n_windows": 20,
                }
            )
            for hour in hours:
                key = f"baseline:BTC-USDT:{venue}:{int(hour)}"
                if not client.set(key, snapshot, nx=True, ex=600):
                    assert json.loads(client.get(key)) == json.loads(snapshot), (
                        "Use disposable Redis"
                    )


def _send(producer, name, run_id, shift=0):
    # Reuse all 26 event IDs across runs. Repeat one trade inside each run.
    batch = [trade | {"replay_run_id": run_id} for trade in _fixture("trades")]
    batch.append(batch[-1].copy())
    if run_id is None:
        for row in batch:
            row["event_ts_us"] += shift
            row["ingest_ts_us"] = now_us()
        # A later event advances the live watermark beyond the last dump minute.
        # Its own minute stays open until the streaming job is cancelled.
        batch.append(
            batch[-1]
            | {
                "trade_id": "tick",
                "event_id": "binance:BTCUSDT:tick",
                "event_ts_us": batch[-1]["event_ts_us"] + 90 * US_PER_SECOND,
            }
        )
    errors = []

    def delivered(error, message):
        if error:
            errors.append(str(error))

    for trade in batch:
        validate(trade, "canonical_trade.v1")
        producer.produce(name, key=trade["symbol"], value=json.dumps(trade), on_delivery=delivered)
    assert producer.flush(10) == 0 and not errors


def _deltas(before, after):
    counts = Counter()
    for key, offset in after.items():
        counts[key[0]] += offset - before[key]
    return counts


def _run_live(monkeypatch, kafka, cfg, reader, before, expected, source):
    from pyflink.datastream import StreamExecutionEnvironment

    # Submit the real unbounded graph, then stop just this test job after the
    # broker has received every output and acknowledged the checkpoint offsets.
    jobs = []
    with monkeypatch.context() as patch:
        patch.setattr(
            StreamExecutionEnvironment,
            "execute",
            lambda env, name: jobs.append(env.execute_async(name)),
        )
        main(["--mode", "live"])
    try:
        settings = {
            "bootstrap.servers": cfg["kafka"]["bootstrap_servers"],
            "group.id": source["properties.group.id"],
            "enable.auto.commit": False,
        }
        with closing(kafka.Consumer(settings)) as monitor:
            ends = topic_offsets(monitor, [source["topic"]])
            targets = [kafka.TopicPartition(*k) for k, end in ends.items() if end]
            deadline = monotonic() + 90
            while monotonic() < deadline:
                counts = _deltas(before, topic_offsets(reader, set(t for t, _ in before)))
                committed = monitor.committed(targets, timeout=5)
                lag = sum(ends[p.topic, p.partition] - max(0, p.offset) for p in committed)
                if counts == expected and lag == 0:
                    print("live checkpoint offsets", [(p.partition, p.offset) for p in committed])
                    return
                sleep(1)
            pytest.fail(f"Live outputs or committed offsets incomplete: {counts}, lag={lag}")
    finally:
        jobs[0].cancel().result()


def _check_outputs(kafka, reader, before, after, outputs, run_id, mode, shift):
    starts = [kafka.TopicPartition(*k, n) for k, n in before.items() if after[k] > n]
    reader.assign(starts)
    rows = defaultdict(list)
    capture = {"features": [], "alerts": []}
    remaining = sum(_deltas(before, after).values())
    deadline = monotonic() + 20
    while remaining and monotonic() < deadline:
        msg = reader.poll(0.25)
        if msg is None:
            continue
        assert not msg.error(), msg.error()
        entry = topic(msg.topic())
        row = json.loads(msg.value())
        validate(row, entry["schema"].removesuffix(".schema.json"))
        assert msg.key() == row[entry["key"]].encode()
        assert (
            before[msg.topic(), msg.partition()]
            <= msg.offset()
            < after[msg.topic(), msg.partition()]
        )
        if "dlq" in outputs and msg.topic() == outputs["dlq"].topic:
            assert row["error_type"] == "DUPLICATE"
            assert json.loads(row["raw_value"]).get("replay_run_id") is None
        else:
            assert row.get("replay_run_id") == run_id
            kind = "features" if msg.topic() == outputs["features"].topic else "alerts"
            capture[kind].append(
                {
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "record": row,
                }
            )
        rows[msg.topic()].append(row)
        remaining -= 1
    assert remaining == 0
    features = rows[outputs["features"].topic]
    fields = ("exchange", "window_start_ts_us", "trade_count", "volume_usd")
    assert Counter(tuple(f[k] for k in fields) for f in features) == Counter(
        (f["exchange"], f["window_start_ts_us"] + shift, f["trade_count"], f["volume_usd"])
        for f in _fixture("features")
    )
    for feature in features:
        assert feature["baseline_volume_usd"] == MEANS[mode].get(feature["exchange"])
    cases = defaultdict(list)
    for alert in rows[outputs["alerts"].topic]:
        assert (live_alert_latency_ms(alert) is None) == (mode == "replay")
        cases[alert["case_id"]].append(alert["alert_type"])
    assert set(cases) == {
        f"BTC-USDT:{a['exchange']}:{a['window_start_ts_us'] + shift}"
        for a in _fixture("alerts")
        if a["alert_type"] == "PUMP_SUSPECTED"
    }
    exports = os.getenv("CG_DETECTOR_TEST_R5_EXPORTS")
    if exports and mode == "live":
        (Path(exports) / "live.json").write_text(json.dumps(capture), encoding="utf-8")
    assert all(types == ["PUMP_SUSPECTED", "DUMP_PHASE"] for types in cases.values())
    print(
        "DET-07",
        run_id or "live",
        "offsets [start,end)",
        [(t, p, n, after[t, p]) for (t, p), n in sorted(before.items()) if n != after[t, p]],
        "cases",
        sorted(cases),
    )
    return {a["alert_id"] for a in rows[outputs["alerts"].topic]}


@pytest.mark.integration
def test_two_replays_and_streaming_live_are_isolated(monkeypatch):
    bootstrap = os.getenv("CG_DETECTOR_TEST_KAFKA")
    replay = os.getenv("CG_DETECTOR_TEST_REDIS_URL")
    live = os.getenv("CG_DETECTOR_TEST_LIVE_REDIS_URL")
    if not (bootstrap and live and replay and os.getenv("CG_FLINK_JARS")):
        pytest.skip("Requires isolated Kafka, live and replay test Redis DBs and Flink JAR")
    assert live != replay
    kafka = pytest.importorskip("confluent_kafka")
    redis = pytest.importorskip("redis")
    pytest.importorskip("pyflink")
    monkeypatch.delenv("CG_REPLAY_RUN_ID", raising=False)
    monkeypatch.setenv("CG_PROFILE", "local")
    monkeypatch.setenv("CG_KAFKA__BOOTSTRAP_SERVERS", bootstrap)
    monkeypatch.setenv("CG_REDIS__URL", live)
    monkeypatch.setenv("CG_REDIS__REPLAY_URL", replay)
    cfg = load_config("local")
    sources = {m: kafka_source_options(cfg, m) for m in MEANS}
    routes = {m: kafka_outputs(cfg, m) for m in MEANS}
    topics = [out.topic for route in routes.values() for out in route.values()]
    group = f"det07-{uuid4().hex[:10]}"
    runs = [f"{group}-a", f"{group}-b"]
    settings = {"bootstrap.servers": bootstrap}
    producer = kafka.Producer(settings)
    with closing(
        kafka.Consumer(settings | {"group.id": group, "enable.auto.commit": False})
    ) as reader:
        live_input = sources["live"]["topic"]
        assert not any(topic_offsets(reader, [live_input]).values()), "Use a fresh test broker"
        start = floor_to_window(now_us(), 60) - 5 * 60 * US_PER_SECOND
        shift = start - _fixture("features")[0]["window_start_ts_us"]
        _seed(redis, live, "live", shift)
        _seed(redis, replay, "replay", 0)
        for run_id in runs:
            _send(producer, sources["replay"]["topic"], run_id)
        _send(producer, live_input, None, shift)
        seen = set()
        for run_id in [*runs, None]:
            mode = "live" if run_id is None else "replay"
            out = routes[mode]
            before = topic_offsets(reader, topics)
            expected = Counter({out["features"].topic: 8, out["alerts"].topic: 4})
            if mode == "live":
                expected[out["dlq"].topic] = 1
                _run_live(monkeypatch, kafka, cfg, reader, before, expected, sources[mode])
            else:
                main(["--mode", "replay", "--replay-run-id", run_id])
            after = topic_offsets(reader, topics)
            # Include inactive topics so cross-mode writes cannot be hidden by filtering.
            assert _deltas(before, after) == expected
            ids = _check_outputs(
                kafka, reader, before, after, out, run_id, mode, shift if mode == "live" else 0
            )
            assert len(ids) == 4 and seen.isdisjoint(ids)
            seen.update(ids)
