"""DET-04/07. Accelerated PyFlink load probe with disposable Redis and no Kafka writes.

The timer starts when the source releases the first event capable of closing
the window. It measures local processing and backlog, not live market latency.
The last minute has no successor and is reported separately on bounded EOF.
"""

import json
import os
from collections import defaultdict
from contextlib import closing
from itertools import accumulate
from math import ceil
from pathlib import Path
from time import monotonic_ns, sleep
from uuid import uuid4

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import US_PER_SECOND, now_us
from detector.baseline import BaselineSettings
from detector.features import feature_key
from detector.multibranch import v2_settings
from detector.source import kafka_source_options
from detector.validation import SourceRecord


def _distribution(samples):
    values = sorted(samples)
    return {"n": len(values)} | {
        f"p{p}": round(values[ceil(p * len(values) / 100) - 1], 3) for p in (50, 95, 99)
    }


def _burst(client, run):
    """Repeat one Binance pump and dump across five symbols and ten minutes."""
    fixture = Path(__file__).with_name("fixtures") / "pump_dump_trades.jsonl"
    original = [json.loads(line) for line in fixture.read_bytes().splitlines()[2:]]
    rows = []
    for index in range(5):
        base = f"V{run[:8].upper()}{index}"
        for venue, mean in (("binance", 1000), ("ALL", 1200)):
            snapshot = {
                "as_of_date": "2025-12-31",
                "mean_volume_usd": mean,
                "std_volume_usd": 200,
                "n_windows": 20,
            }
            key = f"baseline:{base}-USDT:{venue}:10"
            assert client.set(key, json.dumps(snapshot), nx=True, ex=300)
        for cycle in range(5):
            for trade in original:
                if trade["exchange"] != "binance":
                    continue
                trade_id = f"{cycle}-{trade['trade_id']}"
                rows.append(
                    trade
                    | {
                        "base": base,
                        "symbol": f"{base}-USDT",
                        "native_symbol": f"{base}USDT",
                        "trade_id": trade_id,
                        "event_id": f"binance:{base}USDT:{trade_id}",
                        "event_ts_us": trade["event_ts_us"] + cycle * 120 * US_PER_SECOND,
                        "replay_run_id": run,
                    }
                )
    return sorted(rows, key=lambda row: row["event_ts_us"])


@pytest.mark.integration
@pytest.mark.parametrize("extra_get_ms", [0, 100], ids=["normal", "slow"])
def test_v2_load_and_idle_window(tmp_path, extra_get_ms):
    url = os.getenv("CG_DETECTOR_TEST_LATENCY_REDIS_URL")
    if not url:
        pytest.skip("Set CG_DETECTOR_TEST_LATENCY_REDIS_URL to a disposable Redis DB")
    redis = pytest.importorskip("redis")
    pytest.importorskip("pyflink")
    from pyflink.common import Configuration, Types
    from pyflink.datastream import StreamExecutionEnvironment

    from detector.baseline_stream import ScoreBaseline
    from detector.case_stream import case_alerts
    from detector.input_stream import prepare_trades
    from detector.windows import BuildWindowFeatures, assign_trade_watermarks, window_trades

    config = load_config("local", env={})
    cfg = config["detector"]
    v2 = v2_settings(cfg | {"pipeline": "v2"})
    topic = kafka_source_options(config, "replay")["topic"]
    run = uuid4().hex
    with closing(redis.Redis.from_url(url)) as client:
        batch = _burst(client, run)
    idle = tmp_path / "idle-end"

    def emit(item):
        offset, trade = item
        if trade is None:
            sleep(1.5)  # No further trade for longer than this probe's 1 s idle timeout.
            idle.write_text(str(now_us()))
            return
        value = json.dumps(trade | {"ingest_ts_us": now_us()}).encode()
        yield SourceRecord(trade["symbol"].encode(), value, topic, 0, offset)

    class Probe(ScoreBaseline):
        def open(self, runtime_context):
            super().open(runtime_context)
            read = self.reader.get

            def measured(key):
                start = monotonic_ns()
                if extra_get_ms:
                    sleep(extra_get_ms / 1000)
                value = read(key)
                self.elapsed_ms = (monotonic_ns() - start) / 1_000_000
                return value

            self.reader.get = measured

        def process_element(self, value, ctx):
            self.elapsed_ms = None
            for scored in super().process_element(value, ctx):
                yield scored, self.elapsed_ms, now_us()

    params = Configuration()
    # Keep the keyed case operator separate from the diagnostic map. Flink's
    # Python chain optimizer can copy its UID into both nodes of the union.
    params.set_boolean("python.operator-chaining.enabled", False)
    params.set_integer("python.fn-execution.bundle.size", 20)
    params.set_integer("python.fn-execution.bundle.time", 100)
    env = StreamExecutionEnvironment.get_execution_environment(params)
    env.set_parallelism(1)
    source = env.from_collection(list(enumerate([*batch, None]))).flat_map(emit)
    trades, dlq = prepare_trades(source, "replay", ttl_seconds=600, replay_run_id=run)
    timed = assign_trade_watermarks(trades, cfg["watermark_seconds"], idle_timeout_seconds=1)
    windows, late = window_trades(timed, cfg["allowed_lateness_seconds"])
    features = windows.flat_map(BuildWindowFeatures(v2=v2)).disable_chaining()
    key_type = Types.TUPLE([Types.STRING(), Types.STRING(), Types.STRING()])
    samples = features.key_by(lambda row: feature_key(row[0]), key_type=key_type).process(
        Probe(url, BaselineSettings(**cfg.get("baseline", {})))
    )
    alerts = case_alerts(
        samples.map(lambda row: row[0]),
        cfg["pump_rule"],
        cfg["dump_rule"],
        case_merge_minutes=cfg["case_merge_minutes"],
        window_seconds=60,
        allowed_lateness_seconds=cfg["allowed_lateness_seconds"],
        v2=v2,
    )
    output = alerts.map(lambda a: ("alert", a)).union(
        trades.map(lambda r: ("input", (r.trade["event_ts_us"], r.trade["ingest_ts_us"]))),
        samples.map(lambda s: ("score", (s[0].feature, s[1], s[2]))),
        dlq.union(late).map(lambda error: ("error", error)),
    )
    rows = defaultdict(list)
    with closing(output.execute_and_collect()) as reader:
        for kind, value in reader:
            rows[kind].append(value)
    assert not rows["error"] and len(rows["input"]) == len(batch)
    assert len(rows["alert"]) == len(rows["score"]) == 100
    gets, backlog = [], []
    for feature, elapsed, finished in rows["score"]:
        validate(feature, "symbol_features_1m.v1")
        assert feature["replay_run_id"] == run
        if elapsed is not None:
            gets.append(elapsed)
        backlog.extend([(feature["computed_at_ts_us"], 1), (finished, -1)])
    assert len(gets) == 10 and min(gets) >= extra_get_ms
    idle_end = int(idle.read_text())
    delays, terminal = [], []
    for alert in rows["alert"]:
        validate(alert, "alert.v1")
        assert alert["replay_run_id"] == run
        required = alert["window_end_ts_us"] + cfg["watermark_seconds"] * US_PER_SECOND
        releases = [arrival for event, arrival in rows["input"] if event >= required]
        if releases:
            delays.append((alert["detected_at_ts_us"] - min(releases)) / 1000)
        else:
            terminal.append((alert["detected_at_ts_us"] - idle_end) / 1000)
    assert len(terminal) == 10 and min(terminal) >= 0 and min(delays) >= 0
    print(
        json.dumps(
            {
                "run": run,
                "extra_get_ms": extra_get_ms,
                "trades": len(batch),
                "eligible_to_alert_ms": _distribution(delays),
                "redis_get_ms": _distribution(gets),
                "cache_hit_ratio": 1 - len(gets) / len(rows["score"]),
                "peak_features_awaiting_score": max(
                    accumulate(delta for _, delta in sorted(backlog))
                ),
                "pending_at_idle": len(terminal),
                "pending_after_eof": 0,
                "eof_to_alert_ms": _distribution(terminal),
            }
        )
    )
