"""DET-06/07. Record externally visible V2 deliveries across a local Flink restart."""

import json
import os
from collections import Counter
from contextlib import closing
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import US_PER_SECOND
from detector.baseline import ScoredFeature


def _fixture(name):
    path = Path(__file__).with_name("fixtures") / f"pump_dump_{name}.jsonl"
    rows = [json.loads(line) for line in path.read_bytes().splitlines()]
    return [row for row in rows if row["exchange"] == "binance"]


def _business_key(alert):
    run = alert["replay_run_id"]
    return (
        "live" if run is None else "replay",
        run,
        alert["case_id"],
        alert["alert_type"],
        alert["window_start_ts_us"],
        alert["window_end_ts_us"],
        alert["rule_version"],
    )


@pytest.mark.integration
@pytest.mark.parametrize("guarded", [False, True])
def test_v2_recovery_after_visible_dump_before_next_checkpoint(tmp_path, guarded, monkeypatch):
    url = os.getenv("CG_DETECTOR_TEST_REDIS_URL")
    if guarded and not url:
        pytest.skip("Needs disposable Redis 7 for alert identity")
    pytest.importorskip("pyflink")
    from pyflink.common import Configuration, RestartStrategies
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.datastream.checkpoint_storage import FileSystemCheckpointStorage
    from pyflink.table import StreamTableEnvironment

    from detector.case_stream import case_alerts
    from detector.multibranch import v2_settings

    cfg = load_config("local", env={})["detector"] | {"pipeline": "v2"}
    rows = {row["window_start_ts_us"]: row for row in _fixture("features")}
    duration = 60 * US_PER_SECOND
    runs = (f"before-{uuid4().hex}", f"second-{uuid4().hex}")
    expected, pumps, dumps = [], [], []
    for ref in _fixture("alerts"):
        start = ref["window_start_ts_us"]
        for run in runs:
            feature = rows[start] | {
                "schema_version": "1.0",
                "symbol": "BTC-USDT",
                "window_seconds": 60,
                "window_end_ts_us": start + duration,
                "computed_at_ts_us": start + duration + US_PER_SECOND,
                "is_complete": True,
                "replay_run_id": run,
            }
            validate(feature, "symbol_features_1m.v1")
            target = pumps if ref["alert_type"] == "PUMP_SUSPECTED" else dumps
            target.append(ScoredFeature(feature, "redis", "hit"))
            expected.append(_business_key(feature | ref))

    checkpoints = tmp_path / "checkpoints"
    audit = tmp_path / "deliveries.jsonl"
    failed = tmp_path / "failed"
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
        if row[0] == 1:
            yield from pumps
        elif row[0] == 9:
            yield dumps[0]
        elif row[0] == 12:
            yield dumps[1]

    def deliver(alert):
        # The append survives task failure, like an acknowledged at-least-once sink.
        with audit.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(alert, allow_nan=False) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        if alert["alert_type"] == "DUMP_PHASE" and not failed.exists():
            failed.write_text(
                ",".join(p.parent.name for p in checkpoints.glob("*/chk-*/_metadata"))
            )
            raise RuntimeError("DET-06/07 fail after durable delivery, before checkpoint")
        return alert["alert_id"]

    alerts = case_alerts(
        ticks.flat_map(emit),
        cfg["pump_rule"],
        cfg["dump_rule"],
        case_merge_minutes=cfg["case_merge_minutes"],
        window_seconds=60,
        allowed_lateness_seconds=cfg["allowed_lateness_seconds"],
        v2=v2_settings(cfg),
        identity_store=(url, 0.5) if guarded else None,
    )
    with closing(alerts.map(deliver).execute_and_collect()) as reader:
        list(reader)

    assert failed.read_text(), "No completed checkpoint before the injected fault"
    deliveries = [json.loads(line) for line in audit.read_bytes().splitlines()]
    for alert in deliveries:
        validate(alert, "alert.v1")
        assert UUID(alert["alert_id"]).version == 4
    actual = Counter(map(_business_key, deliveries))
    missing, extra = Counter(expected) - actual, actual - Counter(expected)
    identifiers = {alert["alert_id"] for alert in deliveries}
    print(
        f"V2 guarded={guarded} checkpoint {failed.read_text()}, {len(deliveries)} writes, "
        f"{len(identifiers)} UUIDs, {len(actual)} business keys, "
        f"missing={missing.total()}, duplicates={extra.total()}"
    )
    assert not missing and len(actual) == 4 and len(deliveries) == 5
    assert len(identifiers) == (4 if guarded else 5)
    assert len({alert["case_id"] for alert in deliveries}) == 1
    duplicate = next(key for key in expected if key[1] == runs[0] and key[3] == "DUMP_PHASE")
    assert extra == {duplicate: 1}
    if guarded:
        first, retried = [row for row in deliveries if _business_key(row) == duplicate]
        assert first == retried
    if src := os.getenv("CG_DETECTOR_TEST_R5_SRC"):
        monkeypatch.syspath_prepend(src)
        from cg_serving.sink_logic import apply_case_update

        cases = {}
        for alert in deliveries:
            run = alert["replay_run_id"]
            cases[run] = apply_case_update(cases.get(run), alert)
        counts = [cases[run]["alert_count"] for run in runs]
        print("R5 case alert counts", counts)
        assert counts == ([2, 2] if guarded else [3, 2])
