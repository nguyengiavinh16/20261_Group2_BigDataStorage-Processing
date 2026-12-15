import json

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.paths import contracts_dir
from normalizer.dedup import TtlDedupSet
from normalizer.gaps import EnvelopeSeqGapTracker, TradeGapTracker
from normalizer.job import (
    decode_source_row,
    encode_kafka_record,
    kafka_sink_options,
    kafka_source_options,
    process_onchain_record,
    process_raw_record,
)
from normalizer.metrics import FlinkNormalizerMetrics
from normalizer.normalize import NormalizerPipeline, normalize_envelope
from normalizer.onchain import adapt_eth_transfer


def _raw_samples() -> list[str]:
    path = contracts_dir() / "samples" / "raw_envelope.valid.jsonl"
    return [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def test_binance_sample_normalizes_to_buy():
    trades, dlq = normalize_envelope(_raw_samples()[0], source_topic="raw.trades.binance.v1")
    assert not dlq
    (t,) = trades
    validate(t, "canonical_trade.v1")
    assert t["symbol"] == "BTC-USDT" and t["taker_side"] == "buy"
    assert t["event_ts_us"] == 1794812400121000
    assert t["event_id"] == "binance:BTCUSDT:5123349010"


def test_okx_sample_normalizes_to_sell():
    trades, dlq = normalize_envelope(_raw_samples()[1], source_topic="raw.trades.okx.v1")
    assert not dlq and trades[0]["taker_side"] == "sell" and trades[0]["exchange"] == "okx"


def test_captured_samples_all_normalize_and_validate():
    cap_dir = contracts_dir() / "samples" / "captured"

    def wrap(source: str, native_symbol: str | None, payload: dict, seq: int) -> str:
        return json.dumps(
            {
                "schema_version": "1.0",
                "source": source,
                "channel": "trade",
                "native_symbol": native_symbol,
                "ingest_ts_us": 1797349540000000,
                "collector_id": "test",
                "conn_id": f"{source}-cap",
                "seq": seq,
                "replay_run_id": None,
                "payload": payload,
            }
        )

    # Binance live capture
    b_trades = 0
    for idx, line in enumerate((cap_dir / "binance.jsonl").read_text(encoding="utf-8").splitlines()):
        if not line.strip():
            continue
        payload = json.loads(line)
        trades, dlq = normalize_envelope(
            wrap("binance", payload["data"]["s"], payload, idx),
            source_topic="raw.trades.binance.v1",
        )
        assert not dlq
        for t in trades:
            validate(t, "canonical_trade.v1")
            b_trades += 1
    assert b_trades > 50

    # OKX live capture
    o_trades = 0
    for idx, line in enumerate((cap_dir / "okx.jsonl").read_text(encoding="utf-8").splitlines()):
        if not line.strip() or line.strip() == "pong":
            continue
        payload = json.loads(line)
        if "data" not in payload:
            continue
        trades, dlq = normalize_envelope(
            wrap("okx", payload["arg"]["instId"], payload, idx),
            source_topic="raw.trades.okx.v1",
        )
        assert not dlq
        for t in trades:
            validate(t, "canonical_trade.v1")
            o_trades += 1
    assert o_trades > 20

    # Coinbase live capture (tests maker->taker inversion and fractional ISO-8601 Z timestamps)
    c_trades = 0
    for idx, line in enumerate((cap_dir / "coinbase.jsonl").read_text(encoding="utf-8").splitlines()):
        if not line.strip():
            continue
        payload = json.loads(line)
        if payload.get("type") not in ("match", "last_match"):
            continue
        trades, dlq = normalize_envelope(
            wrap("coinbase", payload["product_id"], payload, idx),
            source_topic="raw.trades.coinbase.v1",
        )
        assert not dlq
        for t in trades:
            expected_side = "buy" if payload["side"] == "sell" else "sell"
            assert t["taker_side"] == expected_side
            validate(t, "canonical_trade.v1")
            c_trades += 1
    assert c_trades > 5

    # Kraken v2 live capture (tests BTC/USD + multi-trade array + fractional ISO-8601 Z timestamps)
    k_trades = 0
    for idx, line in enumerate((cap_dir / "kraken.jsonl").read_text(encoding="utf-8").splitlines()):
        if not line.strip():
            continue
        payload = json.loads(line)
        if payload.get("channel") != "trade":
            continue
        trades, dlq = normalize_envelope(
            wrap("kraken", payload["data"][0]["symbol"], payload, idx),
            source_topic="raw.trades.kraken.v1",
        )
        assert not dlq
        for t in trades:
            assert t["symbol"] in ("BTC-USD", "ETH-USD")
            validate(t, "canonical_trade.v1")
            k_trades += 1
    assert k_trades >= 2


def test_dlq_branches_preserve_kafka_coordinates():
    # PARSE_ERROR (payload string)
    trades, dlq = normalize_envelope(
        _raw_samples()[2],
        source_topic="raw.trades.binance.v1",
        partition=2,
        offset=7,
        key="BTCUSDT",
    )
    assert not trades
    validate(dlq[0], "dlq_record.v1")
    assert dlq[0]["error_type"] == "PARSE_ERROR"
    assert dlq[0]["source_topic"] == "raw.trades.binance.v1"
    assert dlq[0]["source_partition"] == 2
    assert dlq[0]["source_offset"] == 7
    assert dlq[0]["source_key"] == "BTCUSDT"

    # UNKNOWN_SYMBOL
    env = json.loads(_raw_samples()[0])
    env["payload"]["data"]["s"] = "FOOBARUSDT"
    trades, dlq = normalize_envelope(json.dumps(env), source_topic="raw.trades.binance.v1")
    assert not trades and dlq[0]["error_type"] == "UNKNOWN_SYMBOL"
    validate(dlq[0], "dlq_record.v1")

    # INVALID_VALUE (price=0, negative qty, NaN, bool)
    for bad_price in ("0", "-1.5", "nan", True):
        bad_env = json.loads(_raw_samples()[0])
        bad_env["payload"]["data"]["p"] = bad_price
        trades, dlq = normalize_envelope(json.dumps(bad_env), source_topic="raw.trades.binance.v1")
        assert not trades and dlq[0]["error_type"] == "INVALID_VALUE"
        validate(dlq[0], "dlq_record.v1")

    # PARSE_ERROR (broken JSON envelope)
    trades, dlq = normalize_envelope("{not json", source_topic="raw.trades.binance.v1", partition=1, offset=99)
    assert not trades and dlq[0]["error_type"] == "PARSE_ERROR"
    assert dlq[0]["source_partition"] == 1 and dlq[0]["source_offset"] == 99
    validate(dlq[0], "dlq_record.v1")


def test_dedup_gaps_and_pipeline():
    dedup = TtlDedupSet(ttl_us=1_000_000, max_size=2)
    assert not dedup.is_duplicate("k1", current_us=100)
    assert dedup.is_duplicate("k1", current_us=500_000)
    assert not dedup.is_duplicate("k1", current_us=1_000_200)  # expired

    gaps = TradeGapTracker()
    assert gaps.observe("binance", "BTCUSDT", 10) == 0
    assert gaps.observe("binance", "BTCUSDT", 13) == 2
    assert gaps.observe("okx", "BTC-USDT", 100, step=1) == 0
    assert gaps.observe("okx", "BTC-USDT", 102, step=2) == 0

    seq_gaps = EnvelopeSeqGapTracker()
    assert seq_gaps.observe("okx", "c1", 0) == 0
    assert seq_gaps.observe("okx", "c1", 3) == 2

    pipe = NormalizerPipeline()
    t1, d1 = pipe.process_trade_raw(_raw_samples()[0], source_topic="raw.trades.binance.v1", current_us=1000)
    t2, d2 = pipe.process_trade_raw(_raw_samples()[0], source_topic="raw.trades.binance.v1", current_us=2000)
    assert len(t1) == 1 and not d1
    assert not t2 and not d2 and pipe.stats.duplicates_dropped == 1

    ft, fd = process_raw_record(
        _raw_samples()[0], source_topic="raw.trades.binance.v1", partition=0, offset=12, key="BTCUSDT"
    )
    assert len(ft) == 1 and not fd


def test_flink_kafka_wiring_keys_and_metadata():
    cfg = load_config()
    src_opts = kafka_source_options(
        cfg, topic_pattern=r"^raw\.trades\..*\.v1$", group_id="cg-normalizer"
    )
    assert src_opts["topic-pattern"] == r"^raw\.trades\..*\.v1$"
    assert src_opts["scan.startup.mode"] == "group-offsets"
    assert src_opts["properties.auto.offset.reset"] == "earliest"

    sink_opts = kafka_sink_options(cfg, "canonical.trades.v1")
    assert sink_opts["topic"] == "canonical.trades.v1"
    assert sink_opts["key.fields"] == "record_key"
    assert sink_opts["sink.delivery-guarantee"] == "at-least-once"

    k, val, t_name, part, off = decode_source_row((b"BTCUSDT", b"{}", "raw.trades.binance.v1", 2, 41))
    assert (k, val, t_name, part, off) == ("BTCUSDT", "{}", "raw.trades.binance.v1", 2, 41)

    trade_rec = {"symbol": "BTC-USDT", "event_id": "binance:BTCUSDT:1"}
    tk, tv = encode_kafka_record(trade_rec, "canonical.trades.v1")
    assert tk == "BTC-USDT"
    assert json.loads(tv) == trade_rec

    onchain_rec = {"token_address": "0xdac17f958d2ee523a2206206994597c13d831ec7", "event_id": "eth:1"}
    ok, _ = encode_kafka_record(onchain_rec, "canonical.onchain_transfers.v1")
    assert ok == "0xdac17f958d2ee523a2206206994597c13d831ec7"

    dlq_rec = {"source_topic": "raw.trades.okx.v1", "error_type": "PARSE_ERROR"}
    dk, _ = encode_kafka_record(dlq_rec, "dlq.normalizer.v1")
    assert dk == "raw.trades.okx.v1"


def test_onchain_lifecycle_timestamps_confirmations_and_reorg():
    usdt_log = {
        "address": "0xDAC17F958D2EE523A2206206994597C13D831EC7",
        "transactionHash": "0x" + "b" * 64,
        "blockNumber": "0x100",
        "logIndex": "0x3",
        "topics": [
            "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
            "0x0000000000000000000000001111111111111111111111111111111111111111",
            "0x0000000000000000000000002222222222222222222222222222222222222222",
        ],
        "data": "0x5d21dba00",
        "removed": False,
    }
    tr = adapt_eth_transfer(usdt_log, ingest_ts_us=1794812400000000, head_block_number=0x110)
    validate(tr, "onchain_transfer.v1")
    assert tr["token_symbol"] == "USDT"
    assert tr["amount"] == 25000.0 and tr["amount_usd"] == 25000.0
    assert tr["amount_raw"] == "25000000000"
    assert tr["status"] == "confirmed"

    # Unknown token -> amount=None, amount_raw preserves uint256 string
    unknown_log = {**usdt_log, "address": "0x" + "9" * 40, "data": "0x" + "f" * 20}
    tr_unk = adapt_eth_transfer(unknown_log, ingest_ts_us=1794812400000000)
    validate(tr_unk, "onchain_transfer.v1")
    assert tr_unk["token_symbol"] is None and tr_unk["amount"] is None
    assert len(tr_unk["amount_raw"]) > 20

    # Pipeline: new_head provides real block_ts_us AND promotes pending -> confirmed after 12 confirmations
    pipe = NormalizerPipeline(required_confirmations=12)

    def eth_env(channel: str, payload: dict, seq: int, ingest_ts_us: int = 1794812499000000) -> str:
        return json.dumps(
            {
                "schema_version": "1.0",
                "source": "eth_rpc",
                "channel": channel,
                "native_symbol": None,
                "ingest_ts_us": ingest_ts_us,
                "collector_id": "c",
                "conn_id": "e",
                "seq": seq,
                "replay_run_id": None,
                "payload": payload,
            }
        )

    # Head at block 0x100 (256), timestamp 1794812000 (s) -> 1794812000_000_000 us
    h1, d_h1 = pipe.process_onchain_raw(
        eth_env("new_head", {"number": "0x100", "timestamp": hex(1794812000), "parentHash": "0x" + "0" * 64}, 0)
    )
    assert not h1 and not d_h1

    # Log at block 0x100 arrives -> pending, block_ts_us comes from new_head (NOT ingest_ts_us!)
    out1, _ = pipe.process_onchain_raw(eth_env("transfer_log", usdt_log, 1))
    assert len(out1) == 1
    assert out1[0]["status"] == "pending"
    assert out1[0]["block_ts_us"] == 1794812000_000_000
    validate(out1[0], "onchain_transfer.v1")

    # Duplicate pending is dropped
    dup_out, _ = pipe.process_onchain_raw(eth_env("transfer_log", usdt_log, 2))
    assert not dup_out and pipe.stats.duplicates_dropped == 1

    # Head advances to 0x10b (267): 267 - 256 + 1 = 12 confirmations -> promotes pending -> confirmed!
    promoted, _ = pipe.process_onchain_raw(
        eth_env("new_head", {"number": "0x10b", "timestamp": hex(1794812132), "parentHash": "0x" + "0" * 64}, 3)
    )
    assert len(promoted) == 1
    assert promoted[0]["status"] == "confirmed"
    assert promoted[0]["event_id"] == out1[0]["event_id"]
    validate(promoted[0], "onchain_transfer.v1")

    # Reorg retraction still emits even after pending/confirmed
    out_reorg, _ = pipe.process_onchain_raw(
        eth_env("transfer_log", {**usdt_log, "removed": True}, 4)
    )
    assert len(out_reorg) == 1 and out_reorg[0]["status"] == "retracted"
    validate(out_reorg[0], "onchain_transfer.v1")


def test_job_process_onchain_record_and_metrics():
    raw_env = json.dumps(
        {
            "schema_version": "1.0",
            "source": "eth_rpc",
            "channel": "transfer_log",
            "native_symbol": None,
            "ingest_ts_us": 1794812400000000,
            "collector_id": "test",
            "conn_id": "c1",
            "seq": 1,
            "replay_run_id": None,
            "payload": {
                "address": "0xdac17f958d2ee523a2206206994597c13d831ec7",
                "transactionHash": "0x" + "b" * 64,
                "blockNumber": "0x1464b5b",
                "logIndex": "0x1",
                "topics": [
                    "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
                    "0x000000000000000000000000aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "0x000000000000000000000000bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                ],
                "data": "0x00000000000000000000000000000000000000000000000000000000000f4240",
                "removed": False,
            },
        }
    )
    transfers, dlqs = process_onchain_record(raw_env)
    assert len(transfers) == 1 and not dlqs
    assert transfers[0]["token_symbol"] == "USDT"
    assert transfers[0]["amount"] == 1.0
    validate(transfers[0], "onchain_transfer.v1")

    class FakeCounter:
        def __init__(self) -> None:
            self.value = 0

        def inc(self, n: int = 1) -> None:
            self.value += n

    class FakeGroup:
        def __init__(self) -> None:
            self.counters: dict[str, FakeCounter] = {}
            self.children: dict[tuple[str, str], FakeGroup] = {}

        def add_group(self, k: str, v: str):
            return self.children.setdefault((k, v), FakeGroup())

        def counter(self, name: str):
            return self.counters.setdefault(name, FakeCounter())

    fg = FakeGroup()
    metrics = FlinkNormalizerMetrics(fg)
    metrics.inc_records("binance")
    metrics.inc_dlq("PARSE_ERROR")
    metrics.inc_duplicate("okx")
    metrics.inc_gap("binance", 3)
    metrics.observe_ingest_lag_ms(75)

    assert fg.children[("exchange", "binance")].counters["cg_normalizer_records_total"].value == 1
    assert fg.children[("error_type", "PARSE_ERROR")].counters["cg_normalizer_dlq_total"].value == 1
    assert fg.children[("exchange", "okx")].counters["cg_normalizer_duplicates_total"].value == 1
    assert fg.children[("exchange", "binance")].counters["cg_normalizer_gaps_total"].value == 3
    assert fg.counters["cg_normalizer_ingest_lag_ms_count"].value == 1
    assert fg.counters["cg_normalizer_ingest_lag_ms_sum"].value == 75
    assert fg.children[("le", "50")].counters["cg_normalizer_ingest_lag_ms_bucket"].value == 0
    assert fg.children[("le", "100")].counters["cg_normalizer_ingest_lag_ms_bucket"].value == 1
    assert fg.children[("le", "+Inf")].counters["cg_normalizer_ingest_lag_ms_bucket"].value == 1
