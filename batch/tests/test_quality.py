import os
import shutil

import pytest

from cg_batch import quality
from cg_batch.jobs import data_quality as job


def test_reason_categories():
    assert quality.reason_category(None) == "valid"
    assert quality.reason_category("UNKNOWN_SYMBOL") == "unknown_symbols"
    assert quality.reason_category("UNTRACKED_TOKEN") == "unknown_symbols"
    assert quality.reason_category("PARSE_ERROR") == "schema_errors"
    assert quality.reason_category("BAD_TX") == "schema_errors"
    assert quality.reason_category("WHATEVER") == "other"


def test_gaps():
    assert quality.sequence_gaps([5, 1, 2, 2, 4]) == 1  # 3 missing; the duplicate 2 is not a gap
    assert quality.sequence_gaps([]) == 0
    assert quality.minute_gaps(range(1430)) == 10
    assert quality.minute_gaps(range(2000)) == 0


def test_rows_and_dlq_attribution():
    agg = {
        "dt": "2020-11-03",
        "source": "live",
        "records_in": 10,
        "records_valid": 8,
        "distinct_valid": 7,
        "schema_errors": 2,
        "unknown_symbols": None,
        "gaps": 3,
    }
    rows = job.to_rows([agg], computed_at_ts_us=5)
    assert rows[0]["duplicates"] == 1 and rows[0]["unknown_symbols"] == 0 and rows[0]["gaps"] == 3
    assert rows[0]["late_events"] is None
    dlq = [
        {"dt": "2020-11-03", "topic": "dlq.normalizer.v1", "n": 4},
        {"dt": "2020-11-03", "topic": "dlq.detector.v1", "n": 1},
    ]
    out = quality.add_dlq(rows, dlq, computed_at_ts_us=5)
    by = {r["source"]: r for r in out}
    assert by["live"]["dlq_count"] == 4
    assert by["detector"] == quality.dq_row(
        "2020-11-03",
        "detector",
        records_in=0,
        records_valid=0,
        distinct_valid=0,
        dlq_count=1,
        computed_at_ts_us=5,
    )
    assert set(out[0]) == set(quality.DQ_FIELDS)


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    if not (os.environ.get("JAVA_HOME") or shutil.which("java")):
        pytest.skip("no Java for a local Spark session")
    import sys

    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .appName("cg-test-quality")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


TRADES = (
    "dt string, source string, exchange string, symbol string, trade_id string, event_id string, "
    "event_ts_us bigint, ingest_ts_us bigint, reject_reason string"
)


def test_trade_and_kline_quality_in_spark(spark):
    s = 1_000_000
    rows = [
        # binance_vision: ids 1,2,4 (+ duplicate 2) → 1 gap, 1 duplicate; one parse error, one unknown
        ("d", "binance_vision", "binance", "X", "1", "e1", 0, 0, None),
        ("d", "binance_vision", "binance", "X", "2", "e2", 0, 0, None),
        ("d", "binance_vision", "binance", "X", "2", "e2", 0, 0, None),
        ("d", "binance_vision", "binance", "X", "4", "e4", 0, 0, None),
        ("d", "binance_vision", None, None, None, None, None, None, "PARSE_ERROR"),
        ("d", "binance_vision", None, None, None, None, None, None, "UNKNOWN_SYMBOL"),
        # live: lags 1 s and 40 s → one late event (allowed 30 s)
        ("d", "live", "binance", "X", "10", "l1", 0, 1 * s, None),
        ("d", "live", "binance", "X", "11", "l2", 0, 40 * s, None),
    ]
    got = {r["source"]: r for r in job.trade_quality(spark.createDataFrame(rows, TRADES), 30)}
    bv = job.to_rows([got["binance_vision"]], 1)[0]
    assert (bv["records_in"], bv["records_valid"], bv["duplicates"]) == (6, 4, 1)
    assert (bv["schema_errors"], bv["unknown_symbols"], bv["gaps"]) == (1, 1, 1)
    assert bv["late_events"] is None and bv["p95_ingest_lag_ms"] is None
    live = job.to_rows([got["live"]], 1)[0]
    assert live["late_events"] == 1 and live["gaps"] == 0
    assert live["p95_ingest_lag_ms"] == 40_000.0

    klines = spark.createDataFrame(
        [("d", "k", "ETH", m * 60 * s, None) for m in range(1430)]
        + [("d", "k", None, None, "NOT_USD_QUOTED")],
        "dt string, source string, asset string, minute_ts_us bigint, reject_reason string",
    )
    k = job.to_rows(job.kline_quality(klines), 1)[0]
    assert (k["records_in"], k["gaps"], k["schema_errors"]) == (1431, 10, 1)
