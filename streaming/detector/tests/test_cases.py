import json
from contextlib import closing

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.timeutil import US_PER_SECOND
from detector.baseline import ScoredFeature
from detector.cases import CaseTracker, advance_case, build_alert
from detector.job import main
from detector.rules import evaluate_scored_feature

CFG = load_config("local", env={})["detector"]
WINDOW_SECONDS = 60
WINDOW_US = WINDOW_SECONDS * US_PER_SECOND
GAP_US = CFG["case_merge_minutes"] * 60 * US_PER_SECOND
SAMPLE = json.loads(
    (contracts_dir() / "samples" / "symbol_features_1m.valid.jsonl")
    .read_text(encoding="utf-8")
    .splitlines()[0]
)
START_US = SAMPLE["window_start_ts_us"]


def scored(start_us=START_US, *, price_change_pct=None, **fields):
    feature = (
        SAMPLE
        | {
            "window_start_ts_us": start_us,
            "window_end_ts_us": start_us + WINDOW_US,
            "computed_at_ts_us": SAMPLE["computed_at_ts_us"] + start_us - START_US,
            "price_change_pct": (
                SAMPLE["price_change_pct"] if price_change_pct is None else price_change_pct
            ),
            "replay_run_id": "first-run",
        }
        | fields
    )
    validate(feature, "symbol_features_1m.v1")
    return ScoredFeature(feature, "redis", "hit")


def advance(previous, feature):
    return advance_case(previous, feature, CFG["pump_rule"], CFG["dump_rule"], gap_us=GAP_US)


@pytest.mark.parametrize("setting", ["-1", "1.5", "true"])
def test_invalid_case_gap_config(setting, monkeypatch, capsys):
    monkeypatch.setenv("CG_DETECTOR__CASE_MERGE_MINUTES", setting)
    with pytest.raises(SystemExit, match="2"):
        main(["--mode", "replay"])
    assert "detector.case_merge_minutes" in capsys.readouterr().err


def test_dump_at_merge_boundary_renews_case():
    opened, pump = advance(None, scored())
    assert pump.alert_type == "PUMP_SUSPECTED"
    boundary_us = START_US + WINDOW_US + GAP_US
    merged, dump = advance(opened, scored(boundary_us, price_change_pct=-25.0))
    assert dump.alert_type == "DUMP_PHASE"
    assert merged.case.case_id == opened.case.case_id
    assert merged.case.last_window_end_ts_us == boundary_us + WINDOW_US

    renewed, dump = advance(
        merged, scored(boundary_us + WINDOW_US + GAP_US, price_change_pct=-25.0)
    )
    assert dump.alert_type == "DUMP_PHASE"
    assert renewed.case.case_id == opened.case.case_id


def test_case_expires_one_microsecond_after_merge_boundary():
    opened, _ = advance(None, scored())
    expired_us = START_US + WINDOW_US + GAP_US + 1
    closed, dump = advance(opened, scored(expired_us, price_change_pct=-25.0))
    assert closed.case is None
    assert dump is None

    restarted, pump = advance(closed, scored(expired_us))
    assert pump.alert_type == "PUMP_SUSPECTED"
    assert restarted.case.case_id == f"{SAMPLE['symbol']}:{SAMPLE['exchange']}:{expired_us}"


def test_revisions_can_emit_first_alert_for_latest_window_only():
    quiet, hit = advance(None, scored(price_change_pct=0.0))
    assert hit is None
    opened, hit = advance(quiet, scored(is_complete=False))
    assert hit.alert_type == "PUMP_SUSPECTED"
    assert "INCOMPLETE_WINDOW" in {reason["code"] for reason in hit.reasons}
    assert advance(opened, scored()) == (opened, None)

    end_us = START_US + WINDOW_US
    newer, hit = advance(opened, scored(end_us, price_change_pct=0.0))
    assert hit is None
    assert advance(newer, scored(START_US, price_change_pct=-25.0)) == (newer, None)
    assert newer.case.last_window_end_ts_us == end_us


def test_historical_pump_does_not_reopen_case_after_dump_without_pump():
    dump, hit = advance(None, scored(START_US + WINDOW_US, price_change_pct=-25.0))
    assert hit is None
    assert dump.case is None
    assert advance(dump, scored()) == (dump, None)


def boundary_inputs():
    # Both runs start on the same minute. Only an alert can renew the deadline.
    boundary = START_US + WINDOW_US + GAP_US
    outside = boundary + WINDOW_US
    return [
        scored(),
        scored(replay_run_id="second-run"),
        scored(boundary),
        scored(boundary, replay_run_id="second-run", price_change_pct=0.0),
        scored(outside, replay_run_id="second-run"),
        scored(boundary + WINDOW_US + GAP_US, price_change_pct=-25.0),
        scored(
            outside + WINDOW_US + GAP_US + WINDOW_US,
            replay_run_id="second-run",
            price_change_pct=-25.0,
        ),
    ]


def assert_boundary_alerts(alerts):
    boundary = START_US + WINDOW_US + GAP_US
    outside = boundary + WINDOW_US
    prefix = f"{SAMPLE['symbol']}:{SAMPLE['exchange']}:"
    first, second = prefix + str(START_US), prefix + str(outside)
    expected = [
        ("first-run", START_US, "PUMP_SUSPECTED", first),
        ("second-run", START_US, "PUMP_SUSPECTED", first),
        ("first-run", boundary, "PUMP_SUSPECTED", first),
        ("second-run", outside, "PUMP_SUSPECTED", second),
        ("first-run", boundary + WINDOW_US + GAP_US, "DUMP_PHASE", first),
    ]
    actual = []
    for alert in alerts:
        validate(alert, "alert.v1")
        actual.append(
            (
                alert["replay_run_id"],
                alert["window_start_ts_us"],
                alert["alert_type"],
                alert["case_id"],
            )
        )
    assert sorted(actual) == sorted(expected)


def test_case_tracker_and_keyed_transitions_agree_across_merge_boundary():
    trackers = {run: CaseTracker(CFG["case_merge_minutes"]) for run in ("first-run", "second-run")}
    progress = {}
    alerts = []
    for item in boundary_inputs():
        feature = item.feature
        run = feature["replay_run_id"]
        tracker = trackers[run]
        symbol, exchange = feature["symbol"], feature["exchange"]
        start = feature["window_start_ts_us"]
        reference = evaluate_scored_feature(
            item,
            CFG["pump_rule"],
            CFG["dump_rule"],
            pump_case_open=tracker.open_pump_case(symbol, exchange, start),
        )
        progress[run], hit = advance(progress.get(run), item)
        assert hit == reference
        if hit is not None:
            case_id = tracker.assign(
                symbol, exchange, start, feature["window_end_ts_us"], hit.alert_type
            )
            assert progress[run].case.case_id == case_id
            alerts.append(
                build_alert(hit, feature, case_id, detected_at_ts_us=feature["computed_at_ts_us"])
            )
    assert progress["second-run"].case is None
    assert_boundary_alerts(alerts)


def flink_alerts(inputs):
    pytest.importorskip("pyflink")
    from pyflink.datastream import StreamExecutionEnvironment

    from detector.case_stream import case_alerts

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    alerts = case_alerts(
        env.from_collection(inputs),
        CFG["pump_rule"],
        CFG["dump_rule"],
        case_merge_minutes=CFG["case_merge_minutes"],
        window_seconds=WINDOW_SECONDS,
        allowed_lateness_seconds=CFG["allowed_lateness_seconds"],
    )
    with closing(alerts.execute_and_collect()) as reader:
        return list(reader)


@pytest.mark.integration
def test_flink_case_merge_boundary_across_replay_runs():
    assert_boundary_alerts(flink_alerts(boundary_inputs()))


@pytest.mark.integration
def test_case_timer_replaces_old_deadline_and_clears_managed_state():
    pytest.importorskip("pyflink")
    from pyflink.datastream import StreamExecutionEnvironment

    from detector.case_stream import DetectCases
    from detector.metrics import US_PER_MILLISECOND

    class InspectTimers(DetectCases):
        def on_timer(self, timestamp, ctx):
            progress, deadline = self.progress.value()
            super().on_timer(timestamp, ctx)
            yield (progress.case.case_id, timestamp, deadline, self.progress.value())

    first = scored()
    renewal = scored(START_US + WINDOW_US + GAP_US)
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    # On bounded input the final watermark fires every remaining event timer.
    stream = (
        env.from_collection([first, renewal])
        .key_by(lambda item: item.feature["symbol"])
        .process(
            InspectTimers(
                CFG["pump_rule"],
                CFG["dump_rule"],
                CFG["case_merge_minutes"],
                WINDOW_SECONDS,
                CFG["allowed_lateness_seconds"],
            )
        )
    )
    with closing(stream.execute_and_collect()) as reader:
        output = list(reader)
    alerts = [record for record in output if isinstance(record, dict)]
    for alert in alerts:
        validate(alert, "alert.v1")
    assert len(alerts) == 2
    assert alerts[0]["case_id"] == alerts[1]["case_id"]
    grace = CFG["allowed_lateness_seconds"] * US_PER_SECOND
    end = renewal.feature["window_end_ts_us"] + GAP_US + WINDOW_US + grace
    deadline = end // US_PER_MILLISECOND
    assert [r for r in output if isinstance(r, tuple)] == [
        (alerts[0]["case_id"], deadline, deadline, None)
    ]


@pytest.mark.integration
def test_flink_cases_are_isolated_by_run_exchange_and_symbol():
    later_us = START_US + WINDOW_US
    inputs = [
        scored(exchange="binance"),
        scored(exchange="binance"),
        scored(exchange="ALL", replay_run_id=None),
        scored(later_us, exchange="binance", price_change_pct=-25.0),
        scored(later_us, exchange="binance", symbol="ETH-USDT", price_change_pct=-25.0),
        scored(later_us, exchange="binance", replay_run_id="second-run", price_change_pct=-25.0),
        scored(later_us, exchange="binance", replay_run_id=None, price_change_pct=-25.0),
        scored(later_us, exchange="okx", price_change_pct=-25.0),
        scored(later_us, exchange="ALL", price_change_pct=-25.0),
        scored(later_us, exchange="ALL", replay_run_id=None, price_change_pct=-25.0),
    ]
    output = flink_alerts(inputs)

    for alert in output:
        validate(alert, "alert.v1")
        assert alert["evidence"]["baseline_source"] == "redis"
        assert alert["symbol"] == SAMPLE["symbol"]
        assert alert["case_id"] == f"{SAMPLE['symbol']}:{alert['exchange']}:{START_US}"
    assert len(output) == 4
    assert {(a["replay_run_id"], a["exchange"], a["alert_type"]) for a in output} == {
        ("first-run", "binance", "PUMP_SUSPECTED"),
        ("first-run", "binance", "DUMP_PHASE"),
        (None, "ALL", "PUMP_SUSPECTED"),
        (None, "ALL", "DUMP_PHASE"),
    }
