"""Unit tests for P4 order-book depth and futures derivatives normalizers (owner: R2)."""

from __future__ import annotations

import json

import pytest

from cryptoguard_common.contracts import validate
from normalizer.adapters import AdapterError
from normalizer.depth import (
    adapt_binance_depth_ws,
    normalize_book_depth_rows,
    normalize_depth_envelope,
    normalize_futures_metrics_row,
    normalize_tardis_book25_row,
)
from normalizer.normalize import NormalizerPipeline

INGEST_TS = 1_767_225_600_123_000


def _wrap_depth(
    payload: dict | str, *, source: str = "binance", channel: str = "depth", native: str = "BTCUSDT"
) -> str:
    return json.dumps(
        {
            "schema_version": "1.0",
            "source": source,
            "channel": channel,
            "native_symbol": native,
            "ingest_ts_us": INGEST_TS,
            "collector_id": "test",
            "conn_id": "bd-1",
            "seq": 0,
            "replay_run_id": None,
            "payload": payload,
        }
    )


def test_adapt_binance_depth_ws_partial_and_diff():
    partial_payload = {
        "stream": "btcusdt@depth20@1000ms",
        "data": {
            "lastUpdateId": 42,
            "bids": [["100.0", "3.0"], ["99.0", "1.0"]],
            "asks": [["102.0", "1.0"], ["103.0", "1.0"]],
        },
    }
    snap = adapt_binance_depth_ws(partial_payload, INGEST_TS)
    assert snap["event_id"] == "binance:BTCUSDT:42"
    assert snap["symbol"] == "BTC-USDT"
    assert snap["depth_mode"] == "snapshot"
    assert snap["event_ts_us"] == INGEST_TS
    assert snap["best_bid"] == 100.0
    assert snap["best_ask"] == 102.0
    assert snap["mid_price"] == 101.0
    assert snap["spread_bps"] == pytest.approx((2.0 / 101.0) * 1e4)
    assert snap["bid_qty_5"] == 4.0 and snap["ask_qty_5"] == 2.0
    assert snap["imbalance_5"] == pytest.approx(2.0 / 6.0)
    assert snap["imbalance_20"] == pytest.approx(2.0 / 6.0)

    diff_payload = {
        "stream": "ethusdt@depth@100ms",
        "data": {
            "e": "depthUpdate",
            "E": 1_767_225_605_000,
            "s": "ETHUSDT",
            "U": 100,
            "u": 105,
            "b": [["2000.0", "2.0"]],
            "a": [["2002.0", "2.0"]],
        },
    }
    diff_snap = adapt_binance_depth_ws(diff_payload, INGEST_TS)
    assert diff_snap["event_id"] == "binance:ETHUSDT:105"
    assert diff_snap["depth_mode"] == "diff"
    assert diff_snap["event_ts_us"] == 1_767_225_605_000_000
    assert diff_snap["imbalance_5"] == 0.0

    # Error branches
    with pytest.raises(AdapterError) as exc_sym:
        adapt_binance_depth_ws(
            {"lastUpdateId": 1, "bids": [], "asks": []}, INGEST_TS, native_symbol="ZZZUSDT"
        )
    assert exc_sym.value.error_type == "UNKNOWN_SYMBOL"

    with pytest.raises(AdapterError) as exc_qty:
        adapt_binance_depth_ws(
            {"lastUpdateId": 1, "bids": [["100", "-1"]], "asks": []},
            INGEST_TS,
            native_symbol="BTCUSDT",
        )
    assert exc_qty.value.error_type == "INVALID_VALUE"

    with pytest.raises(AdapterError) as exc_price:
        adapt_binance_depth_ws(
            {"lastUpdateId": 1, "bids": [["0", "1"]], "asks": []},
            INGEST_TS,
            native_symbol="BTCUSDT",
        )
    assert exc_price.value.error_type == "INVALID_VALUE"

    with pytest.raises(AdapterError) as exc_nan:
        adapt_binance_depth_ws(
            {"lastUpdateId": 1, "bids": [["NaN", "1"]], "asks": []},
            INGEST_TS,
            native_symbol="BTCUSDT",
        )
    assert exc_nan.value.error_type == "INVALID_VALUE"

    with pytest.raises(AdapterError) as exc_schema:
        adapt_binance_depth_ws({"foo": "bar"}, INGEST_TS, native_symbol="BTCUSDT")
    assert exc_schema.value.error_type == "SCHEMA_VIOLATION"


def test_normalize_depth_envelope_dlq_and_pipeline_dedup():
    valid_raw = _wrap_depth(
        {
            "stream": "btcusdt@depth20@1000ms",
            "data": {"lastUpdateId": 99, "bids": [["90000", "2"]], "asks": [["90001", "1"]]},
        }
    )
    pipe = NormalizerPipeline()
    out1, dlq1 = pipe.process_depth_raw(valid_raw, current_us=INGEST_TS)
    assert len(out1) == 1 and not dlq1
    assert pipe.stats.emitted_depth == 1

    # Duplicate event_id is dropped
    out2, dlq2 = pipe.process_depth_raw(valid_raw, current_us=INGEST_TS + 1_000)
    assert not out2 and not dlq2
    assert pipe.stats.duplicates_dropped == 1

    # Every DLQ branch validates against dlq_record.v1
    bad_inputs = [
        ("{broken-json", "PARSE_ERROR"),
        (json.dumps({"not": "envelope"}), "SCHEMA_VIOLATION"),
        (_wrap_depth("{not-json-payload"), "PARSE_ERROR"),
        (
            _wrap_depth({"lastUpdateId": 1, "bids": [], "asks": []}, channel="trade"),
            "SCHEMA_VIOLATION",
        ),
        (
            _wrap_depth({"lastUpdateId": 1, "bids": [], "asks": []}, native="NOPEUSDT"),
            "UNKNOWN_SYMBOL",
        ),
    ]
    for raw, expected_type in bad_inputs:
        snaps, dlqs = normalize_depth_envelope(
            raw, source_topic="raw.depth.binance.v1", partition=0, offset=10, key="BTCUSDT"
        )
        assert not snaps and len(dlqs) == 1
        validate(dlqs[0], "dlq_record.v1")
        assert dlqs[0]["error_type"] == expected_type


def test_normalize_book_depth_futures_metrics_and_tardis():
    rows = [
        {"timestamp": "2025-06-01 00:00:30", "percentage": "-1", "depth": "10", "notional": "1000"},
        {"timestamp": "2025-06-01 00:00:30", "percentage": "1", "depth": "30", "notional": "3000"},
        {"timestamp": "2025-06-01 00:00:30", "percentage": "-5", "depth": "40", "notional": "4000"},
        {"timestamp": "2025-06-01 00:01:00", "percentage": "bad", "depth": "1", "notional": "1"},
        {"timestamp": "2025-06-01 00:01:00", "percentage": "1", "depth": "20", "notional": "2000"},
    ]
    snaps, dlqs = normalize_book_depth_rows(rows, "BTCUSDT", ingest_ts_us=INGEST_TS)
    assert len(snaps) == 2
    assert len(dlqs) == 1
    validate(dlqs[0], "dlq_record.v1")
    assert snaps[0]["bid_depth_1pct"] == 10.0
    assert snaps[0]["ask_depth_1pct"] == 30.0
    assert snaps[0]["bid_depth_5pct"] == 50.0
    assert snaps[0]["imbalance_1pct"] == pytest.approx(-0.5)

    metrics_row = {
        "create_time": "2025-06-01 00:05:00",
        "symbol": "BTCUSDT",
        "sum_open_interest": "85000.5",
        "sum_open_interest_value": "7650000000.0",
        "count_toptrader_long_short_ratio": "1.25",
        "sum_toptrader_long_short_ratio": "1.40",
        "count_long_short_ratio": "1.10",
        "sum_taker_long_short_vol_ratio": "0.95",
    }
    norm_metrics = normalize_futures_metrics_row(metrics_row, ingest_ts_us=INGEST_TS)
    assert norm_metrics["symbol"] == "BTC-USDT"
    assert norm_metrics["sum_open_interest"] == 85000.5
    assert norm_metrics["sum_taker_long_short_vol_ratio"] == 0.95
    assert norm_metrics["event_ts_us"] == 1_748_736_300_000_000

    with pytest.raises(AdapterError) as exc_metrics:
        normalize_futures_metrics_row({**metrics_row, "sum_open_interest": "-5"})
    assert exc_metrics.value.error_type == "INVALID_VALUE"

    tardis_row = {
        "exchange": "binance-futures",
        "symbol": "BTCUSDT",
        "timestamp": "1704067200000000",
        "local_timestamp": "1704067200001000",
    }
    for i in range(25):
        tardis_row[f"bids[{i}].price"] = str(42000.0 - i)
        tardis_row[f"bids[{i}].amount"] = "2.0"
        tardis_row[f"asks[{i}].price"] = str(42001.0 + i)
        tardis_row[f"asks[{i}].amount"] = "1.0"
    norm_tardis = normalize_tardis_book25_row(tardis_row, ingest_ts_us=INGEST_TS)
    assert norm_tardis["symbol"] == "BTC-USDT"
    assert norm_tardis["exchange"] == "binance-futures"
    assert len(norm_tardis["bids"]) == 25 and len(norm_tardis["asks"]) == 25
    assert norm_tardis["bid_qty_5"] == 10.0 and norm_tardis["ask_qty_5"] == 5.0
    assert norm_tardis["bid_qty_20"] == 40.0 and norm_tardis["ask_qty_20"] == 20.0
    assert norm_tardis["imbalance_20"] == pytest.approx(20.0 / 60.0)
