import io
import json
import zipfile

import pytest

from cg_batch import silver, spark_io
from cg_batch.jobs import bronze_to_silver_trades as job
from cryptoguard_common.contracts import validate
from cryptoguard_common.paths import contracts_dir

INGEST = 1_794_812_400_000_000
MIN_0 = 1_604_419_200_000_000  # 2020-11-03T16:00Z
BTC_PRICES = {("BTC", MIN_0): 13_500.0}


def zipped(*lines: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("X.csv", "\n".join(lines) + "\n")
    return buf.getvalue()


def as_contract(rec: dict) -> dict:
    """silver.trades row → CanonicalTrade v1 message (drop `source` and reject fields)."""
    return {k: rec[k] for k in silver.TRADE_FIELDS if k != "source"} | {"schema_version": "1.0"}


def test_parse_bronze_key():
    key = "bronze/binance_vision/spot/klines_1m/BTCUSDT/2020-11-03.zip"
    assert silver.parse_bronze_key(key) == ("klines_1m", "BTCUSDT", "2020-11-03")
    assert silver.parse_bronze_key("s3a://cg-lake/" + key)[1] == "BTCUSDT"
    with pytest.raises(ValueError):
        silver.parse_bronze_key("bronze/ofac/sdn/2026-11-23.xml")


def test_trade_records_btc_pair_ms_and_us_times():
    content = zipped(
        "trade_id,price,qty,quote_qty,time,is_buyer_maker,is_best_match",  # header → skipped
        "1,0.0000100,1000,0.01,1604419200123,True,True",  # ms (2020 files)
        "2,0.0000101,500,0.00505,1604419260456789,false,true",  # µs, minute without a price
        "3,abc,1,1,1604419200000,true,true",
    )
    recs = list(silver.trade_records(content, "GTOBTC", ingest_ts_us=INGEST, prices=BTC_PRICES))
    assert [r["reject_reason"] for r in recs] == [None, None, "PARSE_ERROR"]
    first, second, bad = recs
    assert first["event_id"] == "binance:GTOBTC:1" and first["symbol"] == "GTO-BTC"
    assert first["event_ts_us"] == 1_604_419_200_123_000
    assert first["taker_side"] == "sell"  # buyer is maker → taker sold
    assert first["quote_qty_usd"] == pytest.approx(0.01 * 13_500.0)
    assert first["source"] == "binance_vision" and first["ingest_ts_us"] == INGEST
    assert second["event_ts_us"] == 1_604_419_260_456_789
    assert second["quote_qty_usd"] is None  # no BTC price for that minute → counted as usd_missing
    assert bad["native_symbol"] == "GTOBTC" and bad["source"] == "binance_vision"
    assert bad["reject_raw"].startswith("3,abc") and bad["event_id"] is None
    assert all(set(r) == set(silver.OUT_FIELDS) for r in recs)
    for rec in (first, second):
        validate(as_contract(rec), "canonical_trade.v1")


def test_trade_records_usd_quote_and_unknown_symbol():
    content = zipped("7,3000.5,0.5,1500.25,1763769600000000,false,true")
    (rec,) = silver.trade_records(content, "ETHUSDT", ingest_ts_us=INGEST)
    assert rec["quote_qty_usd"] == 1500.25 and rec["reject_reason"] is None
    validate(as_contract(rec), "canonical_trade.v1")

    rows = zipped("1,1,1,1,1604419200000,true,true")
    unknown = list(silver.trade_records(rows, "NOPEBTC", ingest_ts_us=INGEST))
    assert [(r["reject_reason"], r["native_symbol"]) for r in unknown] == [
        ("UNKNOWN_SYMBOL", "NOPEBTC")
    ]


def test_live_trade_record():
    samples = contracts_dir() / "samples"
    valid = (samples / "canonical_trade.valid.jsonl").read_text("utf-8").splitlines()[0]
    rec = silver.live_trade_record(valid)
    assert rec["reject_reason"] is None and rec["source"] == "live"
    assert rec["quote_qty_usd"] == json.loads(valid)["quote_qty_usd"]
    validate(as_contract(rec), "canonical_trade.v1")

    btc_quoted = json.loads(valid) | {
        "event_id": "binance:GTOBTC:9",
        "symbol": "GTO-BTC",
        "base": "GTO",
        "quote": "BTC",
        "native_symbol": "GTOBTC",
        "quote_qty": 0.02,
        "quote_qty_usd": None,
        "event_ts_us": MIN_0 + 5,
    }
    converted = silver.live_trade_record(json.dumps(btc_quoted), prices=BTC_PRICES)
    assert converted["quote_qty_usd"] == pytest.approx(270.0)

    for line in (samples / "canonical_trade.invalid.jsonl").read_text("utf-8").splitlines():
        assert silver.live_trade_record(line)["reject_reason"] == "SCHEMA_ERROR"
    bad = silver.live_trade_record("{not json")
    assert (bad["reject_reason"], bad["source"], bad["reject_raw"]) == (
        "PARSE_ERROR",
        "live",
        "{not json",
    )


def test_minute_price_records():
    content = zipped(
        "1604419200000,13500.1,13510,13490,13505.5,12.3,1604419259999,166000,100,6,81000,0",
        # µs open_time (2025+ files)
        "1735689600000000,93500,93600,93400,93550.25,1,1735689659999999,93550,10,1,46000,0",
        "1604419320000,1,1,1,x,1,1,1,1,1,1,0",  # unparsable close
    )
    recs = list(silver.minute_price_records(content, "BTCUSDT"))
    assert [(r["asset"], r["minute_ts_us"], r["price_usd"]) for r in recs[:2]] == [
        ("BTC", MIN_0, 13505.5),
        ("BTC", 1_735_689_600_000_000, 93550.25),
    ]
    assert recs[0]["source"] == silver.KLINES_SOURCE and recs[2]["reject_reason"] == "PARSE_ERROR"
    assert all(set(r) == set(silver.PRICE_OUT_FIELDS) for r in recs)
    gto = zipped("1604419200000,1,1,1,1,1,1,1,1,1,1,0")
    (not_usd,) = silver.minute_price_records(gto, "GTOBTC")
    assert not_usd["reject_reason"] == "NOT_USD_QUOTED"


def test_job_select_keys():
    keys = [
        "bronze/binance_vision/spot/trades/GTOBTC/2020-11-03.zip",
        "bronze/binance_vision/spot/trades/GTOBTC/2020-11-04.zip",
        "bronze/binance_vision/spot/trades/ETHUSDT/2020-11-03.zip",
        "bronze/binance_vision/spot/trades/GTOBTC/",  # folder marker
    ]
    assert job.select_keys(keys, ["2020-11-03"]) == sorted([keys[0], keys[2]])
    assert job.select_keys(keys, ["2020-11-03", "2020-11-04"], ["GTOBTC"]) == keys[:2]


def test_job_day_predicate_merges_contiguous_days():
    days = ["2020-11-02", "2018-08-17", "2020-11-03", "2020-10-31", "2020-11-01"]
    assert [(a.isoformat(), b.isoformat()) for a, b in spark_io.day_ranges(days)] == [
        ("2018-08-17", "2018-08-18"),
        ("2020-10-31", "2020-11-04"),
    ]
    assert spark_io.day_predicate("t.event_ts", ["2020-11-03"]) == (
        "((t.event_ts >= TIMESTAMP '2020-11-03 00:00:00'"
        " AND t.event_ts < TIMESTAMP '2020-11-04 00:00:00'))"
    )
    with pytest.raises(ValueError):
        spark_io.day_predicate("t.event_ts", [])


def test_job_frames_and_schema():
    rows = [f"{i},0.00001,10,0.0001,1604419200000,true,true" for i in range(5)]
    content = zipped(*rows, "9,y,1,1,1604419200000,true,true")
    recs = silver.trade_records(content, "GTOBTC", ingest_ts_us=INGEST, prices=BTC_PRICES)
    frames = list(spark_io.to_frames(recs, silver.OUT_FIELDS, "2020-11-03", size=2))
    assert [len(f) for f in frames] == [2, 2, 2]  # 5 rows + 1 reject, in chunks of 2
    last = frames[-1]
    assert list(last.columns) == [*silver.OUT_FIELDS, "dt"] and set(last["dt"]) == {"2020-11-03"}
    assert str(last["event_ts_us"].dtype) == "Int64"
    assert last["event_ts_us"].isna().tolist() == [False, True]
    assert spark_io.spark_schema(("event_id", "price", "event_ts_us")) == (
        "event_id string, price double, event_ts_us bigint, dt string"
    )
    assert spark_io.spark_schema(silver.OUT_FIELDS).count(",") == len(silver.OUT_FIELDS)


def test_job_quality_report():
    def row(source, reason, n, usd_missing):
        return {"dt": "2020-11-03", "source": source, "reject_reason": reason, "n": n} | {
            "usd_missing": usd_missing
        }

    rows = [
        row("binance_vision", None, 10, 2),
        row("binance_vision", "PARSE_ERROR", 1, 1),
        row("live", "SCHEMA_ERROR", 3, 3),
    ]
    assert job.quality_report(rows) == [
        {
            "dt": "2020-11-03",
            "source": "binance_vision",
            "records_in": 11,
            "records_valid": 10,
            "rejected": {"PARSE_ERROR": 1},
            "usd_missing": 2,
        },
        {
            "dt": "2020-11-03",
            "source": "live",
            "records_in": 3,
            "records_valid": 0,
            "rejected": {"SCHEMA_ERROR": 3},
            "usd_missing": 0,
        },
    ]
