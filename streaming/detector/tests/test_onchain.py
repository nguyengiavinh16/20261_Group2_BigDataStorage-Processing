"""Exercise DET-08 against local v1 samples only, including the bounded Flink path."""

import json
from contextlib import closing
from dataclasses import replace
from unittest.mock import Mock

import pytest

from cryptoguard_common.contracts import validate
from detector.cases import advance_case
from detector.inflow_simulation import sample, simulate, simulation_inputs
from detector.onchain import REASON, InflowBook, InflowSettings, enrich_pump

CFG, WINDOW, TRANSFER, WALLETS, SCORED = simulation_inputs()
KEY = TRANSFER["token_address"]
T = WINDOW.window_end_ts_us
NOW = WINDOW.decision_ts_us


def delivery(index=TRANSFER["log_index"], **changes):
    tx = (
        TRANSFER
        | {
            "log_index": index,
            "event_id": f"eth:{TRANSFER['tx_hash']}:{index}",
        }
        | changes
    )
    validate(tx, "onchain_transfer.v1")
    return KEY.encode(), tx


def market(**changes):
    feature = SCORED.feature | changes
    validate(feature, "symbol_features_1m.v1")
    return replace(SCORED, feature=feature)


def test_simulation_compares_two_valid_alerts():
    result = simulate()
    assert result["original_wallet"] == {"future_wallet": 1}
    assert result["counts_at_alert"]["future_transfer"] == 2
    assert NOW < result["totals"][3]["ingest_ts_us"] < result["next_decision_ts_us"]
    assert [row["usd"] for row in result["totals"]] == [0, 25000, 25000, 0, 0]
    assert result["counts"] == {"pending": 1, "confirmed": 1, "duplicate": 2, "retracted": 1}
    before, after = result["alerts"]["off"], result["alerts"]["on"]
    for alert in (before, after):
        validate(alert, "alert.v1")
    assert before["case_id"] == after["case_id"] == "ABC-USDT:binance:1794812400000000"
    assert before["evidence"] == after["evidence"]
    assert before["evidence"]["baseline_source"] == "redis"
    assert before["reasons"] == after["reasons"][:-1]
    assert (before["risk_score"], before["severity"], before["rule_version"]) == (
        0.86,
        "high",
        "pump-v1",
    )
    assert (after["risk_score"], after["severity"], after["rule_version"]) == (
        0.91,
        "critical",
        WINDOW.settings.rule_version,
    )
    reason = after["reasons"][-1]
    assert reason["code"] == REASON
    assert (reason["value"], reason["threshold"]) == (25000, 20000)
    assert "Exchange-wide" in reason["description"] and "asset" in reason["description"]


@pytest.mark.parametrize(
    "name,bad",
    [
        ("window_minutes", 0),
        ("min_risk", True),
        ("max_age_days", -1),
        ("threshold_usd", float("nan")),
        ("max_boost", 1.1),
        ("enabled", "true"),
        ("rule_version", ""),
    ],
)
def test_invalid_config(name, bad):
    with pytest.raises(ValueError, match=name):
        replace(WINDOW.settings, **{name: bad})


def test_off_and_replay_never_access_wallets():
    options = CFG["inflow"].copy()
    del options["enabled"]
    off = replace(WINDOW, settings=InflowSettings(**options))
    replay = replace(WINDOW, replay_run_id="market-history")
    get = Mock(side_effect=AssertionError("unexpected GET"))
    for window, status in [(off, "disabled"), (replay, "replay")]:
        book = InflowBook(window)
        book.observe(delivery(), get)
        assert book.attach(SCORED) is SCORED
        assert not book.events and not book.totals and book.counts == {status: 1}
    get.assert_not_called()


def test_window_limits_block_time_and_delivery_cutoff():
    book = InflowBook(WINDOW)
    for idx, ts in enumerate((WINDOW.start_ts_us - 1, WINDOW.start_ts_us, T - 1, T)):
        book.observe(delivery(idx, block_ts_us=ts, ingest_ts_us=NOW), WALLETS.get)
    assert book.totals == {"binance": 50000}
    assert len(book.events) == 2
    book.observe(delivery(1, status="retracted", ingest_ts_us=NOW + 1), WALLETS.get)
    book.observe(delivery(7, ingest_ts_us=NOW + 1), WALLETS.get)
    assert book.counts == {"outside_window": 2, "confirmed": 2, "future_transfer": 2}
    assert book.totals == {"binance": 50000}
    with pytest.raises(ValueError, match="precedes"):
        replace(WINDOW, decision_ts_us=T - 1)


def test_retractions_are_terminal_and_keep_the_original_exchange_and_usd():
    book = InflowBook(WINDOW)
    book.observe(delivery(), WALLETS.get)
    frozen = book.attach(SCORED)
    get = Mock(side_effect=AssertionError("should use the original contribution"))
    for record in [
        delivery(),
        delivery(status="retracted", amount_usd=None),
        delivery(status="retracted", amount_usd=1),
        delivery(),
        delivery(2, status="retracted"),
        delivery(2),
    ]:
        book.observe(record, get)
    assert book.totals == {"binance": 0}
    assert book.attach(SCORED) is SCORED
    assert frozen.inflow.usd == 25000
    assert book.counts == {"confirmed": 1, "retracted": 1, "retracted_first": 1, "duplicate": 4}
    get.assert_not_called()


def test_usd_sum_is_per_venue_with_inclusive_threshold_and_no_float_residue():
    book = InflowBook(WINDOW)
    other = "0x" + "b" * 40
    wallets = WALLETS | {f"exchange_wallet:{other}": "okx"}
    book.observe(delivery(1, amount_usd=19999.90), wallets.get)
    book.observe(delivery(2, to_address=other), wallets.get)
    assert book.attach(SCORED) is SCORED
    assert book.attach(market(exchange="okx")).inflow.usd == 25000
    book.observe(delivery(3, amount_usd=0.10), wallets.get)
    assert book.attach(SCORED).inflow.usd == 20000
    book.observe(delivery(2, status="retracted"), wallets.get)
    assert book.totals == {"binance": 20000, "okx": 0}


@pytest.mark.parametrize(
    "key,payload,reason",
    [
        (KEY, {}, "invalid_transfer"),
        (KEY, None, "invalid_transfer"),
        (KEY, TRANSFER | {"status": "unknown"}, "invalid_transfer"),
        (KEY, TRANSFER | {"log_index": 3}, "invalid_id"),
        (b"wrong", TRANSFER, "wrong_key"),
        (KEY, TRANSFER | {"amount_usd": None}, "missing_usd"),
        (KEY, TRANSFER | {"amount_usd": float("nan")}, "missing_usd"),
        (KEY, TRANSFER | {"amount_usd": float("inf")}, "missing_usd"),
        (KEY, TRANSFER | {"status": "pending"}, "pending"),
    ],
)
def test_bad_transfers_are_counted_before_wallet_access(key, payload, reason):
    book = InflowBook(WINDOW)
    book.observe((key, payload), Mock(side_effect=AssertionError("unexpected GET")))
    assert book.counts == {reason: 1}
    assert not book.events and book.attach(SCORED) is SCORED


def test_wallet_failures_do_not_change_alert_or_block_a_valid_retry():
    book = InflowBook(WINDOW)
    risk = f"wallet_risk:{TRANSFER['from_address']}"
    wallet = json.loads(WALLETS[risk])
    stores = [
        {},
        {f"exchange_wallet:{TRANSFER['to_address']}": "binance"},
        WALLETS | {risk: json.dumps(wallet | {"as_of_date": "2026-11-01"})},
        WALLETS | {risk: json.dumps(wallet | {"risk_score": 0.1})},
        WALLETS | {risk: json.dumps(sample("wallet_risk"))},
    ]
    book.observe(delivery(), Mock(side_effect=TimeoutError))
    for store in stores:
        book.observe(delivery(), store.get)
        assert book.attach(SCORED) is SCORED
    assert book.counts == {
        "redis_error": 1,
        "unknown_exchange": 1,
        "missing_wallet": 1,
        "stale_wallet": 1,
        "low_risk": 1,
        "future_wallet": 1,
    }
    book.observe(delivery(), WALLETS.get)
    assert book.attach(SCORED).inflow.usd == 25000


def test_eligible_inflow_only_boosts_a_matching_pump_once():
    book = InflowBook(WINDOW)
    book.observe(delivery(), WALLETS.get)
    scored = book.attach(SCORED)
    _, hit = advance_case(None, scored, CFG["pump_rule"], CFG["dump_rule"], gap_us=0)
    enhanced = enrich_pump(hit, scored, detected_at_ts_us=NOW)
    assert enrich_pump(enhanced, scored, detected_at_ts_us=NOW) is enhanced
    assert enrich_pump(hit, scored, detected_at_ts_us=NOW - 1) is hit
    assert len(hit.reasons) == 3
    assert enrich_pump(replace(hit, risk_score=0.99), scored, detected_at_ts_us=NOW).risk_score == 1
    dump = replace(hit, alert_type="DUMP_PHASE")
    assert enrich_pump(dump, scored, detected_at_ts_us=NOW) is dump
    for changes in [
        {"exchange": "ALL"},
        {"exchange": "okx"},
        {"replay_run_id": "replay"},
        {"window_end_ts_us": T + 1},
        {"computed_at_ts_us": NOW + 1},
    ]:
        mismatched = replace(market(**changes), inflow=scored.inflow)
        assert enrich_pump(hit, mismatched, detected_at_ts_us=NOW) is hit


@pytest.mark.integration
@pytest.mark.parametrize("pipeline", ["v1", "v2"])
def test_flink_bounded_transfers_through_market_cases(pipeline):
    pytest.importorskip("pyflink")
    from pyflink.datastream import StreamExecutionEnvironment

    from detector.case_stream import case_alerts
    from detector.multibranch import v2_settings
    from detector.onchain_stream import simulate_inflow_stream

    other = "0x" + "a" * 40
    wallets = WALLETS | {f"exchange_wallet:{other}": "coinbase"}
    records = [
        delivery(status="pending"),
        delivery(),
        delivery(),
        delivery(1, amount_usd=10000),
        delivery(1, status="retracted", amount_usd=None),
        delivery(1, status="retracted"),
        delivery(2, status="retracted"),
        delivery(2),
        delivery(3, to_address=other),
        delivery(4, ingest_ts_us=NOW + 1),
        delivery(5, block_ts_us=T),
    ]
    features = [
        market(),
        market(symbol="XYZ-USDT"),
        market(exchange="ALL"),
        market(exchange="okx"),
        market(replay_run_id="isolated"),
        market(symbol="QUIET-USDT", price_change_pct=0.0),
    ]
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    joined = simulate_inflow_stream(
        env.from_collection(features), env.from_collection(records), wallets, WINDOW
    )
    alerts = case_alerts(
        joined,
        CFG["pump_rule"],
        CFG["dump_rule"],
        case_merge_minutes=CFG["case_merge_minutes"],
        window_seconds=SCORED.feature["window_seconds"],
        allowed_lateness_seconds=CFG["allowed_lateness_seconds"],
        clock=lambda: NOW,
        v2=v2_settings(CFG | {"pipeline": pipeline, "v2": {"wallet": True}}),
    )
    with closing(alerts.execute_and_collect()) as reader:
        output = list(reader)
    assert len(output) == 5
    flagged = []
    for alert in output:
        validate(alert, "alert.v1")
        assert alert["detected_at_ts_us"] == NOW
        assert alert["evidence"]["baseline_source"] == "redis"
        assert (
            alert["case_id"]
            == f"{alert['symbol']}:{alert['exchange']}:{SCORED.feature['window_start_ts_us']}"
        )
        if alert["exchange"] == "binance" and alert["replay_run_id"] is None:
            assert (alert["risk_score"], alert["severity"]) == (0.91, "critical")
            assert alert["reasons"][-1]["code"] == REASON
            assert alert["reasons"][-1]["value"] == 25000
            flagged.append(alert["symbol"])
        else:
            assert (alert["risk_score"], alert["severity"]) == (0.86, "high")
            assert all(r["code"] != REASON for r in alert["reasons"])
    assert sorted(flagged) == ["ABC-USDT", "XYZ-USDT"]


@pytest.mark.integration
def test_flink_duplicate_and_retraction_after_local_checkpoint(tmp_path):
    """Fail only the disposable mini-cluster job, between two deliveries of one ID."""
    pytest.importorskip("pyflink")
    from pyflink.common import Configuration, RestartStrategies
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.datastream.checkpoint_storage import FileSystemCheckpointStorage
    from pyflink.table import StreamTableEnvironment

    from detector.onchain_stream import simulate_inflow_stream

    checkpoint_dir = tmp_path / "checkpoints"
    failed = tmp_path / "failed"
    resumed = tmp_path / "resumed"
    config = Configuration()
    config.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    env.enable_checkpointing(1000)
    env.get_checkpoint_config().set_checkpoint_storage(
        FileSystemCheckpointStorage(checkpoint_dir.as_uri())
    )
    env.set_restart_strategy(RestartStrategies.fixed_delay_restart(1, 500))
    table_env = StreamTableEnvironment.create(env)
    # Pace a bounded, checkpointable local source so there is time for a barrier
    # between confirmation and cancellation. No Kafka, network wallets or kind.
    table_env.execute_sql("""
        CREATE TEMPORARY TABLE ticks (num BIGINT) WITH (
          'connector' = 'datagen', 'rows-per-second' = '1',
          'fields.num.kind' = 'sequence', 'fields.num.start' = '1', 'fields.num.end' = '13'
        )
    """)
    ticks = table_env.to_data_stream(table_env.from_path("ticks"))
    pending = delivery(status="pending")
    confirmed = delivery()
    partial = delivery(1, amount_usd=10000)
    cancel = delivery(1, status="retracted", amount_usd=None)

    def emit(row):
        seq = row[0]
        if seq == 9 and not failed.exists():
            checkpoints = list(checkpoint_dir.glob("*/chk-*/_metadata"))
            failed.write_text(",".join(p.parent.name for p in checkpoints))
            raise RuntimeError("DET-08 synthetic failure before duplicate and retraction")
        if failed.exists() and not resumed.exists():
            resumed.write_text(str(seq))
        if seq in (1, 10):
            return confirmed
        if seq == 2:
            return partial
        if seq in (11, 12):
            return cancel
        return pending

    joined = simulate_inflow_stream(env.from_collection([SCORED]), ticks.map(emit), WALLETS, WINDOW)
    with closing(joined.execute_and_collect()) as reader:
        output = list(reader)
    assert failed.read_text() and 2 < int(resumed.read_text()) <= 9
    assert len(output) == 1
    validate(output[0].feature, "symbol_features_1m.v1")
    assert output[0].inflow.usd == 25000
    print(
        f"DET-08 local recovery: checkpoint(s) {failed.read_text()}, "
        f"resumed at tick {resumed.read_text()}, final inflow {output[0].inflow.usd} USD"
    )
