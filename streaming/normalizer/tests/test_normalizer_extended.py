import json

from cryptoguard_common.contracts import validate
from cryptoguard_common.paths import contracts_dir
from normalizer.dedup import TtlDedupSet
from normalizer.gaps import TradeGapTracker
from normalizer.job import parse_and_adapt_raw_json
from normalizer.local_runner import NormalizerEngine


def test_ttl_dedup_and_gap_tracker():
    dedup = TtlDedupSet(ttl_us=1_000_000)
    assert dedup.is_duplicate("id1", 100_000) is False
    assert dedup.is_duplicate("id1", 500_000) is True
    assert dedup.is_duplicate("id1", 1_200_000) is False

    gt = TradeGapTracker()
    assert gt.observe("binance", "PEPEUSDT", 10) == 0
    assert gt.observe("binance", "PEPEUSDT", 11) == 0
    assert gt.observe("binance", "PEPEUSDT", 15) == 3


def test_normalizer_engine_dedups_and_routes_dlq():
    raw_line = (
        (contracts_dir() / "samples" / "raw_envelope.valid.jsonl")
        .read_text(encoding="utf-8")
        .splitlines()[0]
    )
    engine = NormalizerEngine()
    trades1, dlq1 = engine.process_raw_message(
        raw_line, source_topic="raw.trades.binance.v1", current_us=1_794_812_401_000_000
    )
    assert len(trades1) == 1 and not dlq1
    validate(trades1[0], "canonical_trade.v1")

    trades2, dlq2 = engine.process_raw_message(
        raw_line, source_topic="raw.trades.binance.v1", current_us=1_794_812_402_000_000
    )
    assert trades2 == [] and dlq2 == []

    p_trades, p_dlqs = parse_and_adapt_raw_json("{bad json", source_topic="raw.trades.binance.v1")
    assert not p_trades and len(p_dlqs) == 1
    validate(p_dlqs[0], "dlq_record.v1")
