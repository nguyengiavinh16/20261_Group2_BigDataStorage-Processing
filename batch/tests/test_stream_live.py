"""Live on-chain and order book flows of the streaming job: pure record logic, then micro-batches on Iceberg."""

import json
from datetime import datetime, timezone

from cg_batch import onchain, stream
from cg_batch.jobs import stream_onchain, stream_orderbook
from cg_batch.tools import flow_checks
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.reference import token_registry

CFG = load_config("local", env={})
MIN_0 = 1_794_812_400_000_000  # 2026-11-16T07:00Z
SECOND = 1_000_000
KAFKA = "value binary, topic string, partition int, offset bigint, timestamp timestamp"
USDT = "0xdac17f958d2ee523a2206206994597c13d831ec7"
TOKENS = onchain.tracked_tokens(token_registry())


def transfer(log_index: int = 0, *, token: str = USDT, status: str = "pending", **over) -> dict:
    return {
        "schema_version": "1.0",
        "event_id": f"eth:0x{'ab' * 32}:{log_index}",
        "chain": "eth",
        "block_number": 100,
        "block_ts_us": MIN_0,
        "tx_hash": f"0x{'ab' * 32}",
        "log_index": log_index,
        "token_address": token,
        "token_symbol": None,
        "from_address": "0x" + "1" * 40,
        "to_address": "0x" + "2" * 40,
        "amount_raw": "2500000",
        "amount": None,
        "amount_usd": None,
        "status": status,
        "ingest_ts_us": MIN_0 + SECOND,
    } | over


def depth(native: str = "BTCUSDT", update_id: int = 7, **data) -> dict:
    return {
        "schema_version": "1.0",
        "source": "binance",
        "channel": "depth",
        "native_symbol": native,
        "ingest_ts_us": MIN_0,
        "collector_id": "test",
        "conn_id": "bi-1",
        "seq": 0,
        "replay_run_id": None,
        "payload": {
            "stream": f"{native.lower()}@depth20@1000ms",
            "data": {
                "lastUpdateId": update_id,
                "bids": [["100.0", "1.0"], ["99.0", "3.0"]],
                "asks": [["101.0", "2.0"]],
            }
            | data,
        },
    }


def message(value, offset: int = 0, topic: str = "x") -> dict:
    return {
        "value": value if value is None or isinstance(value, str) else json.dumps(value),
        "topic": topic,
        "kafka_partition": 0,
        "kafka_offset": offset,
        "kafka_ts_us": MIN_0 + 2 * SECOND,
    }


def test_onchain_record_fills_amount_usd_and_rejects():
    validate(transfer(), "onchain_transfer.v1")
    rec = stream.onchain_record(message(transfer()), tokens=TOKENS, prices={})
    assert set(rec) == set(stream.ONCHAIN_FIELDS)
    assert (rec["reject_reason"], rec["token_symbol"], rec["amount"], rec["amount_usd"]) == (
        None,
        "USDT",
        2.5,
        2.5,
    )
    weth = next(a for a, i in TOKENS.items() if i.token_symbol == "WETH")
    one_eth = transfer(token=weth, amount_raw=str(10**18))
    assert stream.onchain_record(message(one_eth), tokens=TOKENS, prices={})["amount_usd"] is None
    priced = stream.onchain_record(message(one_eth), tokens=TOKENS, prices={("ETH", MIN_0): 3000.0})
    assert priced["amount_usd"] == 3000.0

    def reason(value):
        return stream.onchain_record(message(value), tokens=TOKENS, prices={})["reject_reason"]

    assert reason("{oops") == reason(None) == "PARSE_ERROR"
    assert reason(transfer(status="maybe")) == "SCHEMA_ERROR"
    assert reason(transfer(token="0x" + "9" * 40)) == "UNTRACKED_TOKEN"


def test_orderbook_record_summarizes_the_book():
    rec = stream.orderbook_record(message(depth()))
    assert set(rec) == set(stream.ORDERBOOK_FIELDS) and rec["reject_reason"] is None
    assert (rec["event_id"], rec["symbol"], rec["snapshot_ts_us"]) == (
        "binance:BTCUSDT:7",
        "BTC-USDT",
        MIN_0,
    )
    assert (rec["best_bid"], rec["best_ask"], rec["mid_price"]) == (100.0, 101.0, 100.5)
    assert round(rec["spread_bps"], 2) == round(1 / 100.5 * 1e4, 2)
    assert (rec["bid_qty_5"], rec["ask_qty_20"], rec["imbalance_5"]) == (4.0, 2.0, (4 - 2) / 6)
    assert json.loads(rec["asks_json"]) == [{"price": 101.0, "qty": 2.0}]
    empty = stream.orderbook_record(message(depth(asks=[])))
    assert (empty["best_ask"], empty["mid_price"], empty["spread_bps"]) == (None, None, None)

    def reason(value):
        return stream.orderbook_record(message(value))["reject_reason"]

    assert reason("[1]") == "PARSE_ERROR"
    assert reason(depth() | {"source": "nope"}) == "SCHEMA_ERROR"
    assert reason(depth(bids=[["NaN", "1"]])) == "SCHEMA_ERROR"
    assert reason(depth(bids=None)) == "SCHEMA_ERROR"
    assert reason(depth(native="CGTUSDT")) == "UNKNOWN_SYMBOL"


def test_onchain_micro_batches_keep_the_strongest_status(lakehouse):
    spark = lakehouse
    table = "cg.silver.onchain_transfers"
    first = [message(transfer(0), 0), message(transfer(1), 1), message("{oops", 2)]
    out = stream_onchain.load_batch(frame(spark, first), 0, CFG)
    assert (out["changed"], out["rejected"]) == (2, {"PARSE_ERROR": 1})
    assert stream_onchain.load_batch(frame(spark, first), 0, CFG)["changed"] == 0  # replay

    # a reorg retracts log 0; pending then retracted in one batch → the later offset wins
    stream_onchain.load_batch(
        frame(spark, [message(transfer(0, status="retracted"), 3), message(transfer(1), 4)]), 1, CFG
    )
    status = {r["log_index"]: r["status"] for r in spark.table(table).collect()}
    assert status == {0: "retracted", 1: "pending"}

    # the AWS job confirms log 1; a late pending message from the stream must not undo that
    spark.sql(
        f"MERGE INTO {table} t USING (SELECT * FROM {table} WHERE log_index = 1) s"
        f" ON t.event_id = s.event_id WHEN MATCHED THEN UPDATE SET t.status = 'confirmed'"
    )
    stream_onchain.load_batch(frame(spark, [message(transfer(1), 5)]), 2, CFG)
    status = {r["log_index"]: r["status"] for r in spark.table(table).collect()}
    assert status == {0: "retracted", 1: "confirmed"}
    assert spark.table("cg.silver.trades_quarantine").count() == 1


def test_orderbook_micro_batches_are_idempotent(lakehouse):
    spark = lakehouse
    msgs = [
        message(depth(update_id=1), 0),
        message(depth(update_id=1), 1),
        message(depth(update_id=2), 2),
    ]
    assert stream_orderbook.load_batch(frame(spark, msgs), 0, CFG)["inserted"] == 2
    assert stream_orderbook.load_batch(frame(spark, msgs), 0, CFG)["inserted"] == 0
    row = spark.table("cg.silver.orderbook_snapshots").where("last_update_id = 2").first()
    assert row["bids"][1]["qty"] == 3.0 and row["symbol"] == "BTC-USDT"
    assert row["snapshot_ts"].timestamp() * SECOND == MIN_0


def test_flow_checks_run_on_the_real_tables(lakehouse):
    spark = lakehouse
    stream_orderbook.load_batch(frame(spark, [message(depth(update_id=1), 0)]), 0, CFG)
    stream_onchain.load_batch(frame(spark, [message(transfer(0), 0)]), 0, CFG)
    since = datetime.fromtimestamp(MIN_0 / SECOND - 60, tz=timezone.utc)
    got = {n: spark.sql(sql).collect() for n, sql in flow_checks.queries("cg", since).items()}
    assert set(got) == set(flow_checks.CHECKS)
    assert got["reconcile"] == [] and got["quarantine"] == []
    book = got["orderbook"][0]
    assert (book["snapshots"], book["crossed"], book["min_levels"]) == (1, 0, 1)
    assert (got["onchain"][0]["transfers"], got["onchain"][0]["blocks_without_rows"]) == (1, 0)
    assert {r["flow"] for r in got["freshness"]} == {"onchain", "orderbook"}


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
