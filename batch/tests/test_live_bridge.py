import json

from cg_batch.tools.live_bridge import CANONICAL, DLQ, route
from cryptoguard_common.contracts import is_valid
from cryptoguard_common.paths import repo_root


def _binance_sample() -> str:
    path = repo_root() / "contracts" / "samples" / "raw_envelope.valid.jsonl"
    return next(line for line in path.read_text().splitlines() if '"source":"binance"' in line)


def test_valid_envelope_goes_to_canonical_keyed_by_symbol():
    out = route(
        _binance_sample(),
        source_topic="raw.trades.binance.v1",
        partition=0,
        offset=7,
        key="BTCUSDT",
    )
    assert [(t, k) for t, k, _ in out] == [(CANONICAL, "BTC-USDT")]
    assert is_valid(out[0][2], "canonical_trade.v1")


def test_broken_message_goes_to_dlq_with_its_position():
    out = route("{not json", source_topic="raw.trades.binance.v1", partition=2, offset=99, key=None)
    assert [(t, k) for t, k, _ in out] == [(DLQ, "raw.trades.binance.v1")]
    record = out[0][2]
    assert (record["source_partition"], record["source_offset"]) == (2, 99)
    assert is_valid(record, "dlq_record.v1")
    json.dumps(record)  # serializable as produced
