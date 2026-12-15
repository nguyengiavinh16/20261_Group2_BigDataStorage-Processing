import gzip
import io
import json
import sys
import zipfile

import pytest

pytest.importorskip("prometheus_client")

from archiver.bronze_archiver import BronzeArchiver, build_bronze_s3_key  # noqa: E402
from collectors.base import GAPS, GapTracker, make_envelope  # noqa: E402
from collectors.binance import BinanceCollector  # noqa: E402
from collectors.binance_depth import BinanceDepthCollector  # noqa: E402
from collectors.coinbase import CoinbaseCollector  # noqa: E402
from collectors.eth_rpc import EthRpcCollector  # noqa: E402
from collectors.kraken import KrakenCollector  # noqa: E402
from collectors.okx import OkxCollector  # noqa: E402
from cryptoguard_common.config import load_config  # noqa: E402
from cryptoguard_common.contracts import validate  # noqa: E402
from cryptoguard_common.paths import contracts_dir  # noqa: E402
from replay.binance_vision import (  # noqa: E402
    iter_zip_rows,
    load_zip_bytes,
    produce_with_backpressure,
    replay_trades,
    to_canonical,
)


def _collector(cls, cfg, symbols, topic_override=None):
    published = []
    topic_name = topic_override or f"raw.trades.{cls.source}.v1"
    c = cls(cfg, symbols, lambda t, k, e: published.append((t, k, e)), topic_name)
    return c, published


def test_make_envelope_matches_contract():
    env = make_envelope(
        source="binance",
        channel="trade",
        native_symbol="BTCUSDT",
        payload={"a": 1},
        collector_id="c",
        conn_id="x",
        seq=0,
        ingest_ts_us=1794812400190000,
    )
    validate(env, "raw_envelope.v1")


def test_binance_url_and_data_message():
    c, published = _collector(
        BinanceCollector, {"ws_url": "wss://stream.binance.com:9443/stream"}, ["BTCUSDT", "ETHUSDT"]
    )
    assert c.url().endswith("?streams=btcusdt@trade/ethusdt@trade")
    frame = {
        "stream": "btcusdt@trade",
        "data": {
            "e": "trade",
            "s": "BTCUSDT",
            "t": 1,
            "p": "1",
            "q": "1",
            "T": 1794812400121,
            "m": False,
        },
    }
    assert c.handle_raw(json.dumps(frame), "b-1", 0)
    assert not c.handle_raw(json.dumps({"result": None, "id": 1}), "b-1", 1)  # subscribe ack
    topic, key, env = published[0]
    assert (topic, key) == ("raw.trades.binance.v1", "BTCUSDT")
    validate(env, "raw_envelope.v1")


def test_invalid_json_is_kept_for_dlq():
    c, published = _collector(BinanceCollector, {"ws_url": "x"}, ["BTCUSDT"])
    assert c.handle_raw("{broken", "b-1", 0)
    assert published[0][2]["payload"] == "{broken"


def test_okx_subscribe_pong_and_count_gaps():
    c, published = _collector(
        OkxCollector, {"ws_url": "wss://ws.okx.com:8443/ws/v5/public"}, ["BTC-USDT"]
    )
    assert c.subscribe_messages()[0]["args"] == [{"channel": "trades", "instId": "BTC-USDT"}]
    # Plain-text pong must be treated as control frame, never published as PARSE_ERROR
    assert not c.handle_raw("pong", "o-1", 0)
    assert not published

    before_gaps = GAPS.labels("okx")._value.get()
    # Aggregated tradeId jumps by count=2 -> NO gap
    f1 = {"arg": {"channel": "trades", "instId": "BTC-USDT"}, "data": [{"tradeId": "10", "count": "1"}]}
    f2 = {"arg": {"channel": "trades", "instId": "BTC-USDT"}, "data": [{"tradeId": "12", "count": "2"}]}
    # True gap: 12 -> 15 with count=1 means 13 and 14 were missed (gap=2)
    f3 = {"arg": {"channel": "trades", "instId": "BTC-USDT"}, "data": [{"tradeId": "15", "count": "1"}]}
    assert c.handle_raw(json.dumps(f1), "o-1", 0)
    assert c.handle_raw(json.dumps(f2), "o-1", 1)
    assert c.handle_raw(json.dumps(f3), "o-1", 2)
    assert published[0][1] == "BTC-USDT"
    assert GAPS.labels("okx")._value.get() - before_gaps == 2


def test_captured_binance_and_okx_streams_have_zero_false_gaps():
    cap_dir = contracts_dir() / "samples" / "captured"

    b_col, b_pub = _collector(
        BinanceCollector, {"ws_url": "wss://stream.binance.com:9443/stream"}, ["BTCUSDT", "ETHUSDT"]
    )
    b_gaps_before = GAPS.labels("binance")._value.get()
    for seq, line in enumerate((cap_dir / "binance.jsonl").read_text(encoding="utf-8").splitlines()):
        if line.strip():
            assert b_col.handle_raw(line, "b-cap", seq)
    assert len(b_pub) > 50
    assert GAPS.labels("binance")._value.get() == b_gaps_before
    for _, _, env in b_pub:
        validate(env, "raw_envelope.v1")

    o_col, o_pub = _collector(
        OkxCollector, {"ws_url": "wss://ws.okx.com:8443/ws/v5/public"}, ["BTC-USDT", "ETH-USDT"]
    )
    o_gaps_before = GAPS.labels("okx")._value.get()
    seq = 0
    for line in (cap_dir / "okx.jsonl").read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        if o_col.handle_raw(line, "o-cap", seq):
            seq += 1
    assert len(o_pub) > 20
    assert GAPS.labels("okx")._value.get() == o_gaps_before
    for _, _, env in o_pub:
        assert isinstance(env["payload"], dict)
        validate(env, "raw_envelope.v1")


def test_coinbase_kraken_depth_and_eth_collectors():
    cb, cb_pub = _collector(
        CoinbaseCollector, {"ws_url": "wss://ws-feed.exchange.coinbase.com"}, ["BTC-USD"]
    )
    assert cb.subscribe_messages()[0]["channels"] == ["matches"]
    assert cb.handle_raw(
        json.dumps({"type": "last_match", "trade_id": 42, "product_id": "BTC-USD", "sequence": 999}),
        "cb-1",
        0,
    )
    assert not cb.handle_raw(json.dumps({"type": "heartbeat"}), "cb-1", 1)
    assert cb_pub[0][1] == "BTC-USD"
    validate(cb_pub[0][2], "raw_envelope.v1")

    # Kraken v2 uses BTC/USD (ISO), not XBT/USD
    kr, kr_pub = _collector(KrakenCollector, {"ws_url": "wss://ws.kraken.com/v2"}, ["BTC/USD"])
    assert kr.subscribe_messages()[0]["params"]["channel"] == "trade"
    assert kr.handle_raw(
        json.dumps(
            {
                "channel": "trade",
                "type": "update",
                "data": [
                    {"symbol": "BTC/USD", "trade_id": 5},
                    {"symbol": "BTC/USD", "trade_id": 6},
                ],
            }
        ),
        "kr-1",
        0,
    )
    assert kr_pub[0][1] == "BTC/USD"
    validate(kr_pub[0][2], "raw_envelope.v1")

    # Binance depth snapshots jump lastUpdateId arbitrarily -> must NOT trigger false gaps
    bd, bd_pub = _collector(
        BinanceDepthCollector,
        {"ws_url": "wss://stream.binance.com:9443/stream"},
        ["BTCUSDT"],
        topic_override="raw.depth.binance.v1",
    )
    assert "@depth20@1000ms" in bd.url()
    bd_gaps_before = GAPS.labels("binance")._value.get()
    assert bd.handle_raw(
        json.dumps({"stream": "btcusdt@depth20@1000ms", "data": {"lastUpdateId": 12, "bids": []}}),
        "bd-1",
        0,
    )
    assert bd.handle_raw(
        json.dumps({"stream": "btcusdt@depth20@1000ms", "data": {"lastUpdateId": 500, "bids": []}}),
        "bd-1",
        1,
    )
    assert GAPS.labels("binance")._value.get() == bd_gaps_before
    assert bd_pub[0][2]["channel"] == "depth"
    validate(bd_pub[0][2], "raw_envelope.v1")

    # ETH RPC: new_head gets non-None key "new_head"; transfer_log gets lowercase token_address
    eth, eth_pub = _collector(
        EthRpcCollector,
        {"ws_url": "wss://ethereum-rpc.publicnode.com"},
        ["0xdac17f958d2ee523a2206206994597c13d831ec7"],
        topic_override="raw.eth.transfers.v1",
    )
    assert len(eth.subscribe_messages()) == 2
    assert eth.handle_raw(
        json.dumps(
            {
                "jsonrpc": "2.0",
                "method": "eth_subscription",
                "params": {"result": {"number": "0x10", "parentHash": "0x" + "0" * 64}},
            }
        ),
        "e-1",
        0,
    )
    assert eth_pub[0][1] == "new_head"
    assert eth_pub[0][2]["channel"] == "new_head"
    assert eth_pub[0][2]["native_symbol"] is None
    assert eth.handle_raw(
        json.dumps(
            {
                "jsonrpc": "2.0",
                "method": "eth_subscription",
                "params": {
                    "result": {
                        "address": "0xDAC17F958D2EE523A2206206994597C13D831EC7",
                        "removed": True,
                    }
                },
            }
        ),
        "e-1",
        1,
    )
    assert eth_pub[1][1] == "0xdac17f958d2ee523a2206206994597c13d831ec7"
    assert eth_pub[1][2]["channel"] == "transfer_log"
    validate(eth_pub[1][2], "raw_envelope.v1")


def test_gap_tracker_and_bronze_archiver_local_without_botocore(tmp_path, monkeypatch):
    gt = GapTracker()
    assert gt.observe("BTCUSDT", 10) == 0
    assert gt.observe("BTCUSDT", 15) == 4
    assert gt.observe("BTCUSDT", 12) == 0  # out-of-order late event does not regress or fake-gap
    assert gt.observe("BTC-USDT", 17, step=2) == 0
    assert gt.observe("BTC-USDT", 20, step=1) == 2

    # Ensure local_dir mode never imports boto3 / botocore
    monkeypatch.setitem(sys.modules, "boto3", None)
    monkeypatch.setitem(sys.modules, "botocore", None)

    key = build_bronze_s3_key("bronze", "canonical.trades.v1", 1794812400121000, 2, 100)
    assert key == "bronze/kafka/canonical.trades.v1/dt=2026-11-16/hour=07/2-100.jsonl.gz"

    arch = BronzeArchiver(local_dir=tmp_path)
    ccfg = arch.consumer_config()
    assert ccfg["auto.offset.reset"] == "earliest"
    assert ccfg["enable.auto.commit"] is False

    arch.ingest_record(
        "canonical.trades.v1",
        0,
        json.dumps({"event_ts_us": 1794812400121000, "symbol": "BTC-USDT"}).encode("utf-8"),
        offset=55,
    )
    uris = arch.flush_all()
    assert len(uris) == 1
    written_file = tmp_path / "bronze/kafka/canonical.trades.v1/dt=2026-11-16/hour=07/0-55.jsonl.gz"
    assert written_file.exists()
    lines = gzip.decompress(written_file.read_bytes()).decode("utf-8").splitlines()
    assert len(lines) == 1 and json.loads(lines[0])["symbol"] == "BTC-USDT"


def test_replay_isolates_topic_handles_backpressure_and_works_without_botocore(tmp_path, monkeypatch):
    def make_zip(csv_text: str) -> bytes:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr("trades.csv", csv_text)
        return buf.getvalue()

    btc_zip = make_zip("2,90000,0.1,9000,1794812402000,False,True\n")
    eth_zip = make_zip("1,3000,1.0,3000,1794812401000000,True,True\n")

    # Local Bronze read must not require boto3 / botocore
    monkeypatch.setitem(sys.modules, "boto3", None)
    monkeypatch.setitem(sys.modules, "botocore", None)
    zip_path = tmp_path / "bronze/binance_vision/spot/trades/BTCUSDT/2026-11-16.zip"
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    zip_path.write_bytes(btc_zip)
    assert load_zip_bytes(load_config(), "BTCUSDT", "2026-11-16", local_dir=tmp_path) == btc_zip

    # BufferError backpressure retry calls poll() and succeeds
    class FakeProducer:
        def __init__(self) -> None:
            self.attempts = 0
            self.polled: list[float] = []
            self.sent: list[tuple[str, str, str]] = []

        def produce(self, topic_name: str, key: str, value: str) -> None:
            self.attempts += 1
            if self.attempts < 3:
                raise BufferError("Local: Queue full")
            self.sent.append((topic_name, key, value))

        def poll(self, timeout: float) -> None:
            self.polled.append(timeout)

    fp = FakeProducer()
    produce_with_backpressure(fp, "replay.canonical.trades.v1", "BTC-USDT", {"symbol": "BTC-USDT"})
    assert fp.attempts == 3
    assert len(fp.sent) == 1
    assert fp.polled == [0.1, 0.1, 0]

    emitted = []
    manifest_out = tmp_path / "manifest.json"
    manifest = replay_trades(
        [
            to_canonical(iter_zip_rows(btc_zip), "BTCUSDT", "run-test"),
            to_canonical(iter_zip_rows(eth_zip), "ETHUSDT", "run-test"),
        ],
        run_id="run-test",
        symbols=["BTCUSDT", "ETHUSDT"],
        dates=["2026-11-16"],
        speed=0,
        publish=lambda t, k, r: emitted.append((t, k, r)),
        manifest_path=manifest_out,
    )
    assert manifest["count"] == 2
    assert manifest_out.exists()
    assert all(t == "replay.canonical.trades.v1" for t, _, _ in emitted)
    assert [r["symbol"] for _, _, r in emitted] == ["ETH-USDT", "BTC-USDT"]
    assert emitted[0][1] == "ETH-USDT"
    assert all(r["replay_run_id"] == "run-test" for _, _, r in emitted)
