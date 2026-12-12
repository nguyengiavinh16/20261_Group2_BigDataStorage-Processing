"""DET-06/07. Recover keyed pump cases in a disposable local Flink job."""

import json
from contextlib import closing
from pathlib import Path

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import US_PER_SECOND
from detector.baseline import ScoredFeature

RUN = "synthetic-btc-pump-dump"
WINDOW_SECONDS = 60


def _fixture(name):
    path = Path(__file__).with_name("fixtures") / f"pump_dump_{name}.jsonl"
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def _scored(row, run=RUN):
    end_us = row["window_start_ts_us"] + WINDOW_SECONDS * US_PER_SECOND
    feature = row | {
        "schema_version": "1.0",
        "symbol": "BTC-USDT",
        "window_seconds": WINDOW_SECONDS,
        "window_end_ts_us": end_us,
        "computed_at_ts_us": end_us + US_PER_SECOND,
        "is_complete": True,
        "replay_run_id": run,
    }
    validate(feature, "symbol_features_1m.v1")
    return ScoredFeature(feature, "redis", "hit")


@pytest.mark.integration
def test_case_recovery_after_pump_checkpoint(tmp_path):
    pytest.importorskip("pyflink")
    from pyflink.common import Configuration, RestartStrategies
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.datastream.checkpoint_storage import FileSystemCheckpointStorage
    from pyflink.table import StreamTableEnvironment

    from detector.case_stream import case_alerts

    cfg = load_config("local", env={})["detector"]
    expected = _fixture("alerts")
    rows = {(f["exchange"], f["window_start_ts_us"]): f for f in _fixture("features")}
    pumps, dumps, unrelated = [], [], []
    for alert in expected:
        row = rows[alert["exchange"], alert["window_start_ts_us"]]
        if alert["alert_type"] == "PUMP_SUSPECTED":
            pumps.append(_scored(row))
        else:
            dumps.append(_scored(row))
            unrelated.append(_scored(row, "other-run"))

    checkpoints = tmp_path / "checkpoints"
    failed = tmp_path / "failed"
    resumed = tmp_path / "resumed"
    config = Configuration()
    config.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    env.enable_checkpointing(1000)
    env.get_checkpoint_config().set_checkpoint_storage(
        FileSystemCheckpointStorage(checkpoints.as_uri())
    )
    env.set_restart_strategy(RestartStrategies.fixed_delay_restart(1, 500))
    table = StreamTableEnvironment.create(env)
    table.execute_sql("""
        CREATE TEMPORARY TABLE ticks (num BIGINT) WITH (
          'connector' = 'datagen', 'rows-per-second' = '1',
          'fields.num.kind' = 'sequence', 'fields.num.start' = '1', 'fields.num.end' = '12'
        )
    """)
    ticks = table.to_data_stream(table.from_path("ticks"))

    def emit(row):
        seq = row[0]
        if seq == 9 and not failed.exists():
            failed.write_text(
                ",".join(p.parent.name for p in checkpoints.glob("*/chk-*/_metadata"))
            )
            raise RuntimeError("DET-06/07 synthetic failure after the two pumps")
        if failed.exists() and not resumed.exists():
            resumed.write_text(str(seq))
        if seq == 1:
            yield from pumps
        elif seq == 10:
            # Retry Binance only. ALL can link its dump only from restored keyed state.
            yield from (p for p in pumps if p.feature["exchange"] == "binance")
        elif seq == 11:
            yield from unrelated
        elif seq == 12:
            yield from dumps

    alerts = case_alerts(
        ticks.flat_map(emit),
        cfg["pump_rule"],
        cfg["dump_rule"],
        case_merge_minutes=cfg["case_merge_minutes"],
        window_seconds=WINDOW_SECONDS,
        allowed_lateness_seconds=cfg["allowed_lateness_seconds"],
    )
    with closing(alerts.execute_and_collect()) as reader:
        output = list(reader)

    assert failed.read_text() and 1 < int(resumed.read_text()) <= 9
    assert len(output) == len({a["alert_id"] for a in output}) == len(expected) == 4
    for alert, reference in zip(output, expected, strict=True):
        validate(alert, "alert.v1")
        assert alert["replay_run_id"] == RUN
        assert {key: alert[key] for key in reference} == reference
    print(
        f"DET-06/07 checkpoint(s) {failed.read_text()}, resumed at tick {resumed.read_text()}, "
        f"run {RUN}, alerts {[(a['alert_type'], a['case_id'], a['alert_id']) for a in output]}"
    )
