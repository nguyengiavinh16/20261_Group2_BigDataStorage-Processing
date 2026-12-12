import json

from cryptoguard_common.contracts import validate
from cryptoguard_common.paths import contracts_dir
from normalizer.dedup import TtlDedupSet
from normalizer.gaps import TradeGapTracker
from normalizer.job import process_raw_record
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


def test_unparseable_payload_goes_to_dlq():
    trades, dlq = normalize_envelope(
        _raw_samples()[2], source_topic="raw.trades.binance.v1", offset=7
    )
    assert not trades
    validate(dlq[0], "dlq_record.v1")
    assert dlq[0]["error_type"] == "PARSE_ERROR" and dlq[0]["source_offset"] == 7


def test_unknown_symbol_goes_to_dlq():
    env = json.loads(_raw_samples()[0])
    env["payload"]["data"]["s"] = "FOOBARUSDT"
    trades, dlq = normalize_envelope(json.dumps(env), source_topic="raw.trades.binance.v1")
    assert not trades and dlq[0]["error_type"] == "UNKNOWN_SYMBOL"


def test_broken_envelope_goes_to_dlq():
    trades, dlq = normalize_envelope("{not json", source_topic="raw.trades.binance.v1")
    assert not trades and dlq[0]["error_type"] == "PARSE_ERROR"


def test_dedup_gaps_and_pipeline():
    dedup = TtlDedupSet(ttl_us=1_000_000, max_size=2)
    assert not dedup.is_duplicate("k1", current_us=100)
    assert dedup.is_duplicate("k1", current_us=500_000)
    assert not dedup.is_duplicate("k1", current_us=1_000_200)  # expired

    gaps = TradeGapTracker()
    assert gaps.observe("binance", "BTCUSDT", 10) == 0
    assert gaps.observe("binance", "BTCUSDT", 13) == 2

    pipe = NormalizerPipeline()
    t1, d1 = pipe.process_trade_raw(_raw_samples()[0], source_topic="raw.trades.binance.v1", current_us=1000)
    t2, d2 = pipe.process_trade_raw(_raw_samples()[0], source_topic="raw.trades.binance.v1", current_us=2000)
    assert len(t1) == 1 and not d1
    assert not t2 and not d2 and pipe.stats.duplicates_dropped == 1

    # Flink pure helper matches normalize_envelope
    ft, fd = process_raw_record(_raw_samples()[0], source_topic="raw.trades.binance.v1")
    assert len(ft) == 1 and not fd


def test_onchain_transfer_decimals_unknown_token_and_reorg():
    # USDT (6 decimals): 25,000 USDT = 25_000_000_000 = 0x5d21dba00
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

    # Pipeline allows reorg retraction even after seeing original event_id
    pipe = NormalizerPipeline()
    env_ok = {
        "schema_version": "1.0",
        "source": "eth_rpc",
        "channel": "transfer_log",
        "native_symbol": None,
        "ingest_ts_us": 1794812400000000,
        "collector_id": "c",
        "conn_id": "e",
        "seq": 0,
        "replay_run_id": None,
        "payload": usdt_log,
    }
    env_reorg = {**env_ok, "seq": 1, "payload": {**usdt_log, "removed": True}}
    out1, _ = pipe.process_onchain_raw(json.dumps(env_ok))
    out2, _ = pipe.process_onchain_raw(json.dumps(env_reorg))
    assert out1[0]["status"] == "pending"
    assert out2[0]["status"] == "retracted"


def test_job_process_onchain_record():
    from normalizer.job import process_onchain_record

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
