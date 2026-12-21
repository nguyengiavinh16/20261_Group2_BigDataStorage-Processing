"""BAT-15: pure record logic, then whole micro-batches against an in-memory Iceberg catalog."""

import json
from collections import Counter
from datetime import datetime, timezone

import pytest

from cg_batch import gold, stream
from cg_batch.jobs import gold_symbol_features, stream_trades
from cg_batch.tools import stream_demo
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.features import volume_zscore

CFG = load_config("local", env={})
MIN_0 = 1_794_812_400_000_000  # 2026-11-16T07:00Z
SECOND = 1_000_000
KAFKA = "value binary, topic string, partition int, offset bigint, timestamp timestamp"


def trade(i: int, *, ts_us: int = MIN_0, qty: float = 1.0, quote: str = "USDT", **over) -> dict:
    price = 2.0
    usd = price * qty if quote == "USDT" else None
    return {
        "schema_version": "1.0",
        "event_id": f"binance:CGT{quote}:{i}",
        "exchange": "binance",
        "symbol": f"CGT-{quote}",
        "base": "CGT",
        "quote": quote,
        "native_symbol": f"CGT{quote}",
        "trade_id": str(i),
        "price": price,
        "qty": qty,
        "quote_qty": price * qty,
        "quote_qty_usd": usd,
        "taker_side": "buy",
        "event_ts_us": ts_us,
        "ingest_ts_us": ts_us + 1000,
    } | over


def message(value, offset: int = 0, *, at_us: int = MIN_0 + 60 * SECOND) -> dict:
    return {
        "value": value if value is None or isinstance(value, str) else json.dumps(value),
        "topic": "canonical.trades.v1",
        "kafka_partition": 0,
        "kafka_offset": offset,
        "kafka_ts_us": at_us,
    }


def test_stream_record_valid_and_every_reject():
    validate(trade(1), "canonical_trade.v1")
    rec = stream.stream_record(message(trade(1), 7), max_future_seconds=60)
    assert set(rec) == set(stream.STREAM_FIELDS)
    assert (rec["reject_reason"], rec["raw_value"], rec["kafka_offset"]) == (None, None, 7)

    def reason(value):
        rec = stream.stream_record(message(value), max_future_seconds=60)
        assert rec["raw_value"] == message(value)["value"] or value is None
        return rec["reject_reason"]

    assert reason("{oops") == "PARSE_ERROR"
    assert reason(None) == "PARSE_ERROR"  # tombstone
    assert reason(json.dumps(trade(1)).replace("2.0", "NaN", 1)) == "PARSE_ERROR"
    assert reason(trade(1, price=-1)) == "SCHEMA_ERROR"
    # broker time is MIN_0 + 60 s, 60 s of clock skew allowed
    assert (
        stream.stream_record(message(trade(1, ts_us=MIN_0 + 120 * SECOND)), max_future_seconds=60)[
            "reject_reason"
        ]
        is None
    )
    assert reason(trade(1, ts_us=MIN_0 + 121 * SECOND)) == "FUTURE_EVENT"


def frame(spark, messages):
    rows = [
        (
            None if m["value"] is None else bytearray(m["value"], "utf-8"),
            m["topic"],
            m["kafka_partition"],
            m["kafka_offset"],
            datetime.fromtimestamp(m["kafka_ts_us"] / SECOND, tz=timezone.utc),
        )
        for m in messages
    ]
    return spark.createDataFrame(rows, KAFKA)


def features(spark) -> dict:
    rows = spark.table("cg.gold.symbol_features_1m").collect()
    return {(r["exchange"], (r["window_start_ts_us"] - MIN_0) // (60 * SECOND)): r for r in rows}


def test_micro_batches_are_idempotent_and_late_trades_fix_their_window(lakehouse):
    spark = lakehouse
    spark.sql(
        "INSERT INTO cg.gold.symbol_baseline VALUES"
        " ('CGT-USDT', 'binance', 7, 2.0D, 1.0D, 60L, 7, DATE'2026-11-16')"
    )
    first = [
        message(trade(1), 0),
        message(trade(1), 1),  # same trade delivered twice
        message(trade(3, ts_us=MIN_0 + 61 * SECOND), 2),
        message("{oops", 3),
    ]
    out = stream_trades.load_batch(frame(spark, first), 0, CFG)
    assert (out["rows_in"], out["rejected"], out["duplicates_in_batch"], out["inserted"]) == (
        4,
        {"PARSE_ERROR": 1},
        1,
        2,
    )
    assert out["windows"] == 2
    f = features(spark)
    assert set(f) == {("binance", 0), ("ALL", 0), ("binance", 1), ("ALL", 1)}
    assert f["binance", 0]["volume_usd"] == 2.0 and f["binance", 0]["volume_z"] == 0.0
    assert not any(
        r["is_complete"] for r in f.values()
    )  # trade 2 is missing between the two minutes

    # crash before the checkpoint commit → Spark replays the same batch
    again = stream_trades.load_batch(frame(spark, first), 0, CFG)
    assert again["inserted"] == 0
    assert spark.table("cg.silver.trades").count() == 2
    (bad,) = spark.table("cg.silver.trades_quarantine").collect()
    assert (bad["kafka_offset"], bad["reject_reason"], bad["raw_value"]) == (
        3,
        "PARSE_ERROR",
        "{oops",
    )

    # 10 minutes late, next micro-batch: minute 0 is recomputed from both trades; minute 1 only becomes complete
    before = features(spark)["binance", 1].asDict()
    late = [message(trade(2, qty=4.0), 4, at_us=MIN_0 + 600 * SECOND)]
    out = stream_trades.load_batch(frame(spark, late), 1, CFG)
    assert (out["late"], out["windows"]) == (1, 2)
    f = features(spark)
    assert f["binance", 0]["trade_count"] == 2 and f["binance", 0]["volume_usd"] == 10.0
    assert f["binance", 0]["volume_z"] == pytest.approx(volume_zscore(10.0, 2.0, 1.0))
    new = {"is_complete": True, "computed_at_ts_us": f["binance", 1]["computed_at_ts_us"]}
    assert f["binance", 1].asDict() == before | new
    assert all(r["is_complete"] for r in f.values())


def test_outage_marks_the_minutes_on_both_sides_until_the_day_is_filled(lakehouse):
    from pyspark.sql import functions as sf

    spark = lakehouse
    minute = 60 * SECOND

    def load(n, *trades):
        stream_trades.load_batch(
            frame(spark, [message(t, i, at_us=t["event_ts_us"]) for i, t in enumerate(trades)]),
            n,
            CFG,
        )
        return {k: r["is_complete"] for k, r in features(spark).items()}

    okx = {"exchange": "okx", "event_id": "okx:CGT-USDT:9", "trade_id": "9"}
    assert all(load(0, *(trade(i, ts_us=MIN_0 + i * minute) for i in (0, 1, 2))).values())
    assert {r["source"] for r in features(spark).values()} == {"live"}
    # collector off for a day (gap across midnight), back at trade 9; OKX ids are not checked
    back = 1440
    got = load(
        1, trade(9, ts_us=MIN_0 + back * minute), trade(9, ts_us=MIN_0 + back * minute, **okx)
    )
    incomplete = {("binance", 2), ("ALL", 2), ("binance", back), ("ALL", back)}
    assert {k for k, ok in got.items() if not ok} == incomplete
    assert ("okx", back) in got
    # the next minute has no hole of its own, and does not hide the earlier one
    got = load(2, trade(10, ts_us=MIN_0 + (back + 1) * minute))
    assert {k for k, ok in got.items() if not ok} == incomplete

    # binance.vision brings the lost trades: the batch job sees no gap, whatever days are loaded around
    lost = [trade(i, ts_us=MIN_0 + 2 * minute + i * SECOND) for i in range(3, 9)]
    trades = spark.table("cg.silver.trades")
    filled = trades.unionByName(
        spark.createDataFrame([t | {"source": "binance_vision"} for t in lost]).drop(
            "schema_version"
        ),
        allowMissingColumns=True,
    )
    assert gold_symbol_features.incomplete_windows(trades).where("gap").count() == 2
    assert gold_symbol_features.incomplete_windows(filled).where("gap").count() == 0
    only_vision = trades.withColumn("source", sf.lit("binance_vision"))
    assert gold_symbol_features.incomplete_windows(only_vision).where("gap").count() == 0


def test_late_trade_recomputes_only_its_minute_and_the_neighbours(lakehouse):
    spark = lakehouse
    minute = 60 * SECOND

    def load(n, *trades):
        stream_trades.load_batch(
            frame(spark, [message(t, i, at_us=t["event_ts_us"]) for i, t in enumerate(trades)]),
            n,
            CFG,
        )
        return features(spark)

    before = load(0, *(trade(i, ts_us=MIN_0 + i * minute) for i in (0, 1, 3, 4, 5, 6)))
    assert {k[1] for k, r in before.items() if not r["is_complete"]} == {1, 3}
    after = load(
        1, trade(2, ts_us=MIN_0 + 1 * minute)
    )  # hours of later minutes must not be recomputed
    changed = {
        k[1] for k, r in after.items() if r["computed_at_ts_us"] != before[k]["computed_at_ts_us"]
    }
    assert changed == {0, 1, 3}
    assert all(r["is_complete"] for r in after.values())


def test_stream_features_equal_the_batch_job(lakehouse):
    spark = lakehouse
    msgs = [message(trade(i, ts_us=MIN_0 + i * 7 * SECOND, qty=i + 1), i) for i in range(30)]
    for n, part in enumerate((msgs[20:], msgs[:10], msgs[10:20])):  # any arrival order
        stream_trades.load_batch(frame(spark, part), n, CFG)
    cols = [c for c in gold.FEATURE_COLUMNS if c != "computed_at_ts_us"]
    streamed = spark.table("cg.gold.symbol_features_1m").select(*cols)
    trades = spark.table("cg.silver.trades")
    batch = gold_symbol_features.mark_incomplete(
        gold_symbol_features.features_df(trades, 0), gold_symbol_features.incomplete_windows(trades)
    ).select(*cols)
    assert sorted(map(str, streamed.collect())) == sorted(map(str, batch.collect()))


def test_usd_is_filled_from_minute_price_when_known(lakehouse):
    spark = lakehouse
    spark.sql(
        f"INSERT INTO cg.silver.minute_price VALUES ('BTC', {MIN_0}L, timestamp_micros({MIN_0}L), 100.0D, 'x')"
    )
    msgs = [
        message(trade(1, quote="BTC"), 0),
        message(trade(2, quote="BTC", ts_us=MIN_0 + 60 * SECOND), 1),
    ]
    stream_trades.load_batch(frame(spark, msgs), 0, CFG)
    got = {r["trade_id"]: r["quote_qty_usd"] for r in spark.table("cg.silver.trades").collect()}
    assert got == {"1": 200.0, "2": None}


def test_minute_quality_counts_duplicates_and_missing_ids(spark):
    from pyspark.sql import functions as sf

    ids = [1, 2, 2, 5]
    msgs = [message(trade(i), n, at_us=MIN_0 + (n + 1) * SECOND) for n, i in enumerate(ids)]
    okx = trade(9) | {"exchange": "okx", "event_id": "okx:CGT-USDT:9"}
    parsed = stream_trades.parse(frame(spark, [*msgs, message(okx, 9, at_us=MIN_0)]), 60)
    valid = parsed.withColumn("event_ts", sf.expr("timestamp_micros(event_ts_us)"))
    rows = {r["exchange"]: r.asDict() for r in stream_trades.minute_quality(valid).collect()}
    b = rows["binance"]
    assert (b["records_in"], b["duplicates"], b["missing_ids"]) == (4, 1, 2)
    assert (b["window_start_ts_us"], b["max_ingest_lag_ms"]) == (MIN_0, 4000.0)
    assert rows["okx"]["missing_ids"] is None


def test_demo_scenario_matches_its_expected_counts():
    sent, late, expected = stream_demo.scenario(1000, end_us=MIN_0, first_id=10)
    recs = [
        stream.stream_record(message(v, at_us=MIN_0), max_future_seconds=60) for v in [*sent, *late]
    ]
    ok = [r for r in recs if r["reject_reason"] is None]
    unique = {r["event_id"]: r for r in ok}
    assert (len(recs), len(unique)) == (expected["messages"], expected["silver_rows"])
    assert len(ok) - len(unique) == expected["duplicates"] == 10 and len(late) == 10
    assert Counter(r["reject_reason"] for r in recs if r["reject_reason"]) == expected["quarantine"]
    assert sum(r["quote_qty_usd"] for r in unique.values()) == pytest.approx(expected["volume_usd"])
    validate(json.loads(sent[0]), "canonical_trade.v1")
