"""DET-08 live branch. Unit checks need neither Flink nor Redis."""

import json
import os
from contextlib import closing
from dataclasses import replace
from decimal import Decimal
from unittest.mock import Mock
from uuid import uuid4

import pytest

from cryptoguard_common.contracts import topic, validate
from cryptoguard_common.timeutil import US_PER_SECOND, floor_to_window, now_us, us_to_iso
from detector.inflow_simulation import sample, simulation_inputs
from detector.live_inflow import (
    MINUTE_US,
    attach_live_inflow,
    decode_transfer,
    snapshot,
    update_transfer,
)
from detector.validation import SourceRecord

_, WINDOW, TX, WALLETS, SCORED = simulation_inputs()
SETTINGS = WINDOW.settings
NOW = WINDOW.decision_ts_us
END = WINDOW.window_end_ts_us
KEY = TX["token_address"].encode()
TOPIC = topic("canonical.onchain_transfers.v1")["name"]


def raw(tx):
    validate(tx, "onchain_transfer.v1")
    return SourceRecord(tx["token_address"].encode(), json.dumps(tx).encode(), TOPIC, 0, 0)


@pytest.mark.parametrize(
    "value",
    [
        None,
        b"[]",
        b"{",
        b"\xff",
        json.dumps(TX | {"replay_run_id": "old"}).encode(),
        json.dumps(TX | {"block_ts_us": float(TX["block_ts_us"])}).encode(),
        json.dumps(TX | {"amount_usd": float("nan"), "status": "retracted"}).encode(),
    ],
)
def test_invalid_wire_data_never_allocates_state(value):
    record = decode_transfer(replace(raw(TX), record_value=value))
    assert update_transfer(None, record, {}.get, SETTINGS, NOW) == (None, None, "invalid_transfer")


def test_retraction_uses_original_minute_and_does_not_rewrite_previous_decision():
    record = decode_transfer(raw(TX))
    assert record == (KEY, TX)
    state, delta, status = update_transfer(None, record, WALLETS.get, SETTINGS, NOW)
    assert status == "confirmed" and delta.exchange == "binance"
    assert update_transfer(state, record, {}.get, SETTINGS, NOW) == (state, None, "duplicate")
    amounts = {delta.minute: delta.usd}
    first = snapshot(SCORED, amounts.get, SETTINGS, NOW)
    cancel = decode_transfer(
        raw(TX | {"status": "retracted", "block_ts_us": END, "amount_usd": None})
    )
    tombstone, undo, status = update_transfer(state, cancel, {}.get, SETTINGS, NOW)
    assert status == "retracted" and undo.minute == delta.minute
    amounts[undo.minute] += undo.usd
    assert snapshot(first, amounts.get, SETTINGS, NOW).inflow is None
    assert first.inflow.usd == Decimal("25000")
    assert update_transfer(tombstone, record, WALLETS.get, SETTINGS, NOW) == (
        tombstone,
        None,
        "duplicate",
    )
    early, change, status = update_transfer(None, cancel, {}.get, SETTINGS, NOW)
    assert status == "retracted_first" and change is None
    assert update_transfer(early, record, WALLETS.get, SETTINGS, NOW) == (early, None, "duplicate")


def test_snapshot_is_half_open_and_ignores_stale_future_or_replay_features():
    amounts = {
        k: Decimal("25000") for k in (WINDOW.start_ts_us - MINUTE_US, WINDOW.start_ts_us, END)
    }
    assert snapshot(SCORED, amounts.get, SETTINGS, NOW).inflow.usd == 25000
    blocked = Mock(side_effect=AssertionError("should not read state"))
    for patch in ({"replay_run_id": "test"}, {"exchange": "ALL"}, {"computed_at_ts_us": NOW + 1}):
        scored = replace(SCORED, feature=SCORED.feature | patch)
        validate(scored.feature, "symbol_features_1m.v1")
        assert snapshot(scored, blocked, SETTINGS, NOW).inflow is None
    assert (
        snapshot(SCORED, blocked, SETTINGS, END + SETTINGS.window_minutes * MINUTE_US).inflow
        is None
    )
    assert attach_live_inflow(SCORED, None, replace(SETTINGS, enabled=False), "", 1, 1) is SCORED


def test_rejected_transfers_and_redis_failure_are_nonfatal():
    for key, patch, status in (
        (b"wrong", {}, "wrong_key"),
        (KEY, {"status": "pending"}, "pending"),
        (KEY, {"ingest_ts_us": NOW + 1}, "future_transfer"),
        (KEY, {"block_ts_us": NOW + 1}, "future_transfer"),
        (KEY, {"amount_usd": None}, "missing_usd"),
        (KEY, {}, "redis_error"),
    ):
        record = decode_transfer(replace(raw(TX | patch), record_key=key))
        assert update_transfer(None, record, Mock(side_effect=OSError), SETTINGS, NOW) == (
            None,
            None,
            status,
        )


@pytest.mark.integration
@pytest.mark.parametrize("kafka", [False, True], ids=["retract", "kafka"])
def test_live_inflow_stream(kafka):
    """Use a bounded paced clock and disposable, expiring wallet keys."""
    url = os.getenv("CG_DETECTOR_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set CG_DETECTOR_TEST_REDIS_URL to a disposable local Redis")
    if kafka and os.getenv("CG_DETECTOR_TEST_ETH_KAFKA") != "1":
        pytest.skip("Set CG_DETECTOR_TEST_ETH_KAFKA=1 with a disposable local ETH topic")
    pytest.importorskip("pyflink")
    from pyflink.common import Configuration
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment
    from redis import Redis

    config = Configuration()
    config.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    if kafka:
        env.add_jars(os.environ["CG_FLINK_JARS"])
    table = StreamTableEnvironment.create(env)
    table.execute_sql("""
        CREATE TEMPORARY TABLE ticks (num BIGINT) WITH (
          'connector' = 'datagen', 'rows-per-second' = '1',
          'fields.num.kind' = 'sequence', 'fields.num.start' = '1', 'fields.num.end' = '13'
        )
    """)
    ticks = table.to_data_stream(table.from_path("ticks"))
    now = now_us()
    end = floor_to_window(now, 60)
    sender, recipient = ("0x" + uuid4().hex + "00000000" for _ in range(2))
    wallet = sample("wallet_risk") | {
        "address": sender,
        "as_of_date": us_to_iso(now)[:10],
        "computed_at_ts_us": now,
    }
    validate(wallet, "wallet_risk.v1")
    with Redis.from_url(url) as client:
        assert client.set(f"wallet_risk:{sender}", json.dumps(wallet), nx=True, ex=180)
        assert client.set(f"exchange_wallet:{recipient}", "binance", nx=True, ex=180)

    tx_hash = "0x" + uuid4().hex + uuid4().hex
    tx = TX | {
        "tx_hash": tx_hash,
        "event_id": f"eth:{tx_hash}:{TX['log_index']}",
        "from_address": sender,
        "to_address": recipient,
        "block_ts_us": end - US_PER_SECOND,
        "ingest_ts_us": now,
    }
    confirmed, removed = raw(tx), raw(tx | {"status": "retracted"})
    scored = replace(
        SCORED,
        feature=SCORED.feature
        | {
            "window_start_ts_us": end - MINUTE_US,
            "window_end_ts_us": end,
            "computed_at_ts_us": now,
        },
    )
    validate(scored.feature, "symbol_features_1m.v1")
    if kafka:
        _kafka_pump(table, ticks, scored, confirmed, url)
        return
    transfers = ticks.filter(lambda row: row[0] in (1, 2, 9)).map(
        lambda row: removed if row[0] == 9 else confirmed
    )
    market = ticks.filter(lambda row: row[0] in (6, 13)).map(lambda row: scored)
    joined = attach_live_inflow(market, transfers, SETTINGS, url, 1.0, 2)
    with closing(joined.execute_and_collect()) as reader:
        first, second = list(reader)
    assert first.feature == second.feature == scored.feature
    assert first.inflow.usd == Decimal("25000")
    assert second.inflow is None


def _kafka_pump(table, ticks, scored, confirmed, url):
    from confluent_kafka import Producer

    from cryptoguard_common.config import load_config
    from detector.case_stream import case_alerts
    from detector.multibranch import v2_settings
    from detector.source import kafka_source_options, kafka_trade_source, transfer_options

    bootstrap = os.environ["CG_DETECTOR_TEST_KAFKA"]
    cfg = load_config("local", env={"CG_KAFKA__BOOTSTRAP_SERVERS": bootstrap})
    options = transfer_options(kafka_source_options(cfg, "live"), "live", enabled=True)
    options.update({"scan.startup.mode": "earliest-offset", "scan.bounded.mode": "latest-offset"})
    producer = Producer({"bootstrap.servers": bootstrap})
    errors = []
    for _ in range(2):
        producer.produce(
            options["topic"],
            key=confirmed.record_key,
            value=confirmed.record_value,
            on_delivery=lambda error, msg: errors.append(error) if error else None,
        )
    assert producer.flush(15) == 0 and not errors
    # Pace a single pump after both confirmations. The ETH input uses real Kafka Row bytes.
    market = ticks.filter(lambda row: row[0] == 13).map(lambda row: scored)
    detector = cfg["detector"] | {"pipeline": "v2", "v2": {"wallet": True}}
    v2 = v2_settings(detector)
    joined = attach_live_inflow(market, kafka_trade_source(table, options), v2.inflow, url, 1.0, 2)
    alerts = case_alerts(
        joined,
        detector["pump_rule"],
        detector["dump_rule"],
        case_merge_minutes=detector["case_merge_minutes"],
        window_seconds=60,
        allowed_lateness_seconds=detector["allowed_lateness_seconds"],
        v2=v2,
    )
    with closing(alerts.execute_and_collect()) as reader:
        (alert,) = list(reader)
    validate(alert, "alert.v1")
    inflow = [r for r in alert["reasons"] if r["code"] == "RISKY_INFLOW_TO_EXCHANGE"]
    assert len(inflow) == 1 and inflow[0]["value"] == 25000
    assert alert["risk_score"] == 0.91 and alert["severity"] == "critical"
