"""DET-04/07 regression for partition skew and a checkpointed replay restart."""

import json
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import US_PER_SECOND
from detector.job import configure_replay_time, replay_checkpoint_storage
from detector.source import kafka_source_options
from detector.validation import SourceRecord


def test_only_bounded_source_uses_the_terminal_watermark():
    env = Mock()
    configure_replay_time(env, "live")
    env.get_config.assert_not_called()
    with replay_checkpoint_storage(env, local_replay=False):
        env.get_checkpoint_config.assert_not_called()
    configure_replay_time(env, "replay")
    env.get_config.return_value.set_auto_watermark_interval.assert_called_once_with(0)
    options = kafka_source_options(load_config("local", env={}), "replay")
    assert options["scan.bounded.mode"] == "latest-offset"


@pytest.mark.integration
def test_bounded_replay_restores_windows_and_seen_ids_after_failure(tmp_path):
    pytest.importorskip("pyflink")
    from pyflink.common import Configuration, RestartStrategies
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment

    cfg = load_config("local", env={})
    topic = kafka_source_options(cfg, "replay")["topic"]
    settings = cfg["detector"]
    fixture = Path(__file__).with_name("fixtures") / "pump_dump_trades.jsonl"
    sample = json.loads(fixture.read_bytes().splitlines()[0])
    later = sample | {
        "trade_id": "2",
        "event_id": f"{sample['exchange']}:{sample['native_symbol']}:2",
        "event_ts_us": sample["event_ts_us"] + 120 * US_PER_SECOND,
    }
    for trade in (sample, later):
        validate(trade, "canonical_trade.v1")
    failure = tmp_path / "failed"

    params = Configuration()
    params.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(params)
    env.set_parallelism(1)
    configure_replay_time(env, "replay")
    env.enable_checkpointing(1000)
    env.set_restart_strategy(RestartStrategies.fixed_delay_restart(1, 500))
    table = StreamTableEnvironment.create(env)
    with replay_checkpoint_storage(env, local_replay=True) as checkpoints:
        assert checkpoints is not None
        _run_fault(table, failure, checkpoints, sample, later, topic, settings)
    assert not checkpoints.exists()


def _run_fault(table, failure, checkpoints, sample, later, topic, settings):
    from detector.input_stream import prepare_trades
    from detector.windows import BuildWindowFeatures, assign_trade_watermarks, window_trades

    def emit(tick):
        seq = tick[0]
        if seq == 7 and not failure.exists():
            failure.write_text(
                ",".join(p.parent.name for p in checkpoints.glob("*/chk-*/_metadata"))
            )
            raise RuntimeError("Injected failure after checkpoint, before the slower partition")
        if seq in (1, 9, 10):
            trade = sample if seq == 9 else later
            yield SourceRecord(
                trade["symbol"].encode(), json.dumps(trade).encode(), topic, int(seq == 9), seq
            )

    table.execute_sql("""
        CREATE TEMPORARY TABLE ticks (num BIGINT) WITH (
          'connector' = 'datagen', 'rows-per-second' = '1',
          'fields.num.kind' = 'sequence', 'fields.num.start' = '1', 'fields.num.end' = '12'
        )
    """)
    records = table.to_data_stream(table.from_path("ticks")).flat_map(emit)
    # Simulate playback lasting longer than a live deduplication TTL.
    trades, errors = prepare_trades(records, "replay", ttl_seconds=1)
    windows, late = window_trades(
        assign_trade_watermarks(trades, settings["watermark_seconds"], 10),
        settings["allowed_lateness_seconds"],
    )
    features = windows.flat_map(BuildWindowFeatures())
    output = features.map(lambda f: ("feature", f)).union(
        errors.union(late).map(lambda err: ("error", err))
    )
    accepted, rejected = [], []
    with closing(output.execute_and_collect()) as reader:
        for kind, row in reader:
            if kind == "error":
                validate(row, "dlq_record.v1")
                rejected.append((row["source_offset"], row["error_type"]))
            else:
                validate(row, "symbol_features_1m.v1")
                assert row["is_complete"] and row["trade_count"] == 1
                if row["exchange"] == sample["exchange"]:
                    accepted.append(row["window_start_ts_us"])
    assert failure.read_text(), "no completed checkpoint before fault"
    assert rejected == [(10, "DUPLICATE")]
    assert len(accepted) == 2 and accepted[1] - accepted[0] == 120 * US_PER_SECOND
