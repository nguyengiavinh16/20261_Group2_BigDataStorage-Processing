import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import epoch_to_us, floor_to_window
from detector.features import features_for_window
from detector.parity import TOLERANCE, compare_features
from detector.validation import SourceRecord, validate_trade
from detector.window_data import TradeWindow

FIXTURES = Path(__file__).with_name("fixtures")


@pytest.fixture
def feature():
    lines = (FIXTURES / "pump_dump_trades.jsonl").read_text().splitlines()
    rows = [json.loads(line) for line in lines[:2]]
    start = floor_to_window(rows[0]["event_ts_us"], 60)
    window = TradeWindow("BTC-USDT", "test", start, start + 60_000_000, tuple(rows), (), ())
    features = features_for_window(window, computed_at_ts_us=start + 60_000_000)
    for row in features:
        validate(row, "symbol_features_1m.v1")
    return next(row for row in features if row["exchange"] == "ALL")


def message(feature, offset=12, partition=0):
    validate(feature, "symbol_features_1m.v1")
    return {"record": feature, "topic": "fixture", "partition": partition, "offset": offset}


def test_final_revision_uses_offset_and_ignores_clock(feature):
    first = message(feature | {"volume_usd": None, "is_complete": False}, 10)
    gold = {k: v for k, v in feature.items() if k not in {"replay_run_id", "schema_version"}}
    gold["computed_at_ts_us"] += 1
    result = compare_features([message(feature), first], [gold], run_id="test")
    assert result["windows"] == result["revisions"] == 1
    assert result["full_match"]


def test_ambiguous_positions_and_mixed_runs_fail(feature):
    with pytest.raises(ValueError, match="replay_run_id"):
        compare_features([message(feature)], [feature], run_id="different")
    with pytest.raises(ValueError, match="Duplicate Kafka"):
        compare_features([message(feature)] * 2, [feature], run_id="test")
    with pytest.raises(ValueError, match="Multiple partitions"):
        compare_features(
            [message(feature), message(feature, partition=1)], [feature], run_id="test"
        )


def test_comparison_reports_missing_extra_and_duplicate_keys(feature):
    other = feature | {"exchange": "okx"}
    result = compare_features([message(feature)], [other, other], run_id="test")
    assert result["missing_in_flink"] == result["duplicate_gold_keys"]
    assert result["missing_in_flink"][0][1] == "okx"
    assert result["extra_in_flink"][0][1] == "ALL"
    assert not result["raw_match"]
    assert not compare_features([], [], run_id="test")["full_match"]


@pytest.mark.parametrize(
    ("name", "value"),
    [("volume_usd", None), ("trade_count", 2.0), ("is_complete", 1), ("close", 100.1)],
)
def test_raw_differences_have_coordinates(feature, name, value):
    result = compare_features([message(feature)], [feature | {name: value}], run_id="test")
    assert not result["raw_match"]
    assert result["field_errors"] == {name: 1}
    assert result["first_errors"][name]["offset"] == 12


def test_tolerance_is_strict_and_null_is_not_zero(feature):
    row = feature | {"volume_z": 0.0}
    for value, expected in [(None, False), (TOLERANCE, False), (TOLERANCE / 2, True)]:
        result = compare_features([message(row)], [row | {"volume_z": value}], run_id="test")
        assert result["raw_match"]
        assert result["full_match"] is expected


def test_two_venues_minute_boundary_and_unknown_sides():
    from cryptoguard_common.config import load_config
    from detector.offline_replay import replay_records

    lines = (FIXTURES / "pump_dump_trades.jsonl").read_text().splitlines()
    a, b = [json.loads(line) for line in lines[:2]]
    boundary = epoch_to_us(1767261660000)
    assert boundary == epoch_to_us(1767261660000000)
    first = a | {"event_ts_us": boundary - 1}
    second = b | {"event_ts_us": boundary, "taker_side": "unknown", "quote_qty_usd": None}
    third = a | {
        "event_ts_us": boundary + 1,
        "event_id": "binance:BTCUSDT:999",
        "trade_id": "999",
        "price": 110,
        "quote_qty": 110,
        "quote_qty_usd": 110,
    }
    data = {"snapshots": {}, "trades": [third, first, second, first]}
    records = replay_records(data, load_config("local", env={})["detector"], "test")
    assert not records["alerts"]
    rows = {}
    for item in records["features"]:
        row = item["record"]
        validate(row, "symbol_features_1m.v1")
        rows[row["window_start_ts_us"], row["exchange"]] = row
    assert len(rows) == len(records["features"]) == 5
    assert rows[boundary - 60_000_000, "ALL"]["trade_count"] == 1
    assert rows[boundary, "okx"]["taker_buy_ratio"] is None
    assert rows[boundary, "binance"]["volume_usd"] == 110
    both = rows[boundary, "ALL"]
    assert both["volume_usd"] is None and both["taker_buy_ratio"] == 0
    assert (both["open"], both["low"], both["high"], both["close"]) == (100, 100, 110, 110)
    assert (both["trade_count"], both["volume_base"], both["vwap"]) == (2, 2, 105)


def test_expired_trade_from_late_side_output_preserves_source():
    pytest.importorskip("pyflink")
    from detector.windows import ReportLateTrade

    raw = (FIXTURES / "pump_dump_trades.jsonl").read_bytes().splitlines()[0]
    record = validate_trade(SourceRecord(b"BTC-USDT", raw, "fixture", 1, 81), "replay")
    ctx = Mock()
    reporter = ReportLateTrade()
    reporter.open(ctx)
    dlq = reporter.map(record)
    validate(dlq, "dlq_record.v1")
    assert dlq["error_type"] == "LATE_EVENT"
    assert (dlq["source_topic"], dlq["source_partition"], dlq["source_offset"]) == (
        "fixture",
        1,
        81,
    )
    assert dlq["raw_value"] == raw.decode()
    reporter.late.inc.assert_called_once_with()
