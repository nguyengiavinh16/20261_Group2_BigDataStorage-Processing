"""DET-04. Bad clock units, a permitted revision, then an expired trade on one stream."""

import json
from contextlib import closing
from pathlib import Path

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import US_PER_SECOND, floor_to_window
from detector.multibranch import v2_settings
from detector.source import kafka_source_options
from detector.validation import SourceRecord


@pytest.mark.integration
def test_rejection_does_not_poison_watermarks_and_late_venue_is_local():
    pytest.importorskip("pyflink")
    from pyflink.common import Configuration
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment

    from detector.input_stream import prepare_trades
    from detector.windows import BuildWindowFeatures, assign_trade_watermarks, window_trades

    cfg = load_config("local", env={})
    target = kafka_source_options(cfg, "live")["topic"]
    settings = cfg["detector"]
    watermark = settings["watermark_seconds"]
    lateness = settings["allowed_lateness_seconds"]
    path = Path(__file__).with_name("fixtures") / "pump_dump_trades.jsonl"
    binance, okx = (json.loads(line) for line in path.read_bytes().splitlines()[:2])
    start = floor_to_window(binance["event_ts_us"], 60)
    boundary = 60 + watermark + 1
    schedule = {
        1: (binance, binance["event_ts_us"] * 1000),
        2: (binance, binance["event_ts_us"]),
        3: (okx, okx["event_ts_us"]),
        4: (binance, start + boundary * US_PER_SECOND),
        7: (binance, start + 15 * US_PER_SECOND),
        8: (binance, start + (boundary + lateness) * US_PER_SECOND),
        11: (binance, start + 20 * US_PER_SECOND),
    }

    def event(tick):
        seq = tick[0]
        if seq in schedule:
            template, ts = schedule[seq]
            trade = template | {
                "trade_id": str(seq),
                "event_ts_us": ts,
                "replay_run_id": None,
                "event_id": f"{template['exchange']}:{template['native_symbol']}:{seq}",
            }
            yield SourceRecord(trade["symbol"].encode(), json.dumps(trade).encode(), target, 0, seq)

    params = Configuration()
    params.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(params)
    env.set_parallelism(1)
    env.get_config().set_auto_watermark_interval(50)
    table = StreamTableEnvironment.create(env)
    table.execute_sql("""
        CREATE TEMPORARY TABLE ticks (num BIGINT) WITH (
          'connector' = 'datagen', 'rows-per-second' = '1',
          'fields.num.kind' = 'sequence', 'fields.num.start' = '1', 'fields.num.end' = '11'
        )
    """)
    source = table.to_data_stream(table.from_path("ticks")).flat_map(event)
    trades, errors = prepare_trades(source, "live", 600, max_future_seconds=watermark)
    windows, late = window_trades(assign_trade_watermarks(trades, watermark, 10), lateness)
    features = windows.flat_map(BuildWindowFeatures(v2_settings(settings | {"pipeline": "v2"})))
    output = features.map(lambda item: ("feature", item[0])).union(
        errors.union(late).map(lambda record: ("error", record))
    )
    revisions, failures = [], []
    with closing(output.execute_and_collect()) as reader:
        for kind, record in reader:
            if kind == "error":
                validate(record, "dlq_record.v1")
                failures.append((record["source_offset"], record["error_type"]))
            else:
                validate(record, "symbol_features_1m.v1")
                if record["window_start_ts_us"] == start:
                    revisions.append(
                        (record["exchange"], record["trade_count"], record["is_complete"])
                    )
    assert sorted(failures) == [(1, "INVALID_VALUE"), (11, "LATE_EVENT")]
    assert revisions == [
        ("ALL", 2, True),
        ("binance", 1, True),
        ("okx", 1, True),
        ("ALL", 3, False),
        ("binance", 2, False),
        ("okx", 1, True),
    ]
