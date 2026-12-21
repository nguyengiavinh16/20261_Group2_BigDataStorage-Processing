import asyncio
import gzip
import io
import json
import sys
import types
import zipfile

import pytest

pytest.importorskip("prometheus_client")

from archiver.bronze_archiver import ARCHIVER_ERRORS, BronzeArchiver, build_bronze_s3_key  # noqa: E402
from collectors.base import (  # noqa: E402
    GAPS,
    RECONNECTS,
    GapTracker,
    SubscriptionError,
    make_envelope,
)
from collectors.binance import BinanceCollector  # noqa: E402
from collectors.coinbase import CoinbaseCollector  # noqa: E402
from collectors.eth_rpc import EthRpcCollector  # noqa: E402
from collectors.kraken import KrakenCollector  # noqa: E402
from collectors.main import _resolve_target  # noqa: E402
from collectors.okx import OkxCollector  # noqa: E402
from cryptoguard_common.config import load_config  # noqa: E402
from cryptoguard_common.contracts import validate  # noqa: E402
from cryptoguard_common.paths import contracts_dir  # noqa: E402
from replay.binance_vision import (  # noqa: E402
    generate_run_id,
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
    f1 = {
        "arg": {"channel": "trades", "instId": "BTC-USDT"},
        "data": [{"tradeId": "10", "count": "1"}],
    }
    f2 = {
        "arg": {"channel": "trades", "instId": "BTC-USDT"},
        "data": [{"tradeId": "12", "count": "2"}],
    }
    # True gap: 12 -> 15 with count=1 means 13 and 14 were missed (gap=2)
    f3 = {
        "arg": {"channel": "trades", "instId": "BTC-USDT"},
        "data": [{"tradeId": "15", "count": "1"}],
    }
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
    for seq, line in enumerate(
        (cap_dir / "binance.jsonl").read_text(encoding="utf-8").splitlines()
    ):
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
        json.dumps(
            {"type": "last_match", "trade_id": 42, "product_id": "BTC-USD", "sequence": 999}
        ),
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


def test_replay_isolates_topic_handles_backpressure_and_works_without_botocore(
    tmp_path, monkeypatch
):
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

    # Disk-backed iter_zip_rows(Path), bad-row isolation, from/to manifest fields, and auto run_id
    bad_and_good_zip = make_zip(
        "10,90000,0.1,9000,1794812400000,False,True\n"
        "11,not-a-price,0.1,9000,1794812401000,False,True\n"
        "12,90100,0.2,18020,1794812402000,True,True\n"
    )
    disk_zip = tmp_path / "disk.zip"
    disk_zip.write_bytes(bad_and_good_zip)
    stats: dict[str, int] = {"skipped_bad_rows": 0}
    emitted2 = []
    manifest2 = replay_trades(
        [
            to_canonical(
                iter_zip_rows(disk_zip),
                "BTCUSDT",
                generate_run_id(),
                from_ts_us=1794812400000000,
                to_ts_us=1794812405000000,
                stats=stats,
            )
        ],
        run_id="auto-run-1",
        symbols=["BTCUSDT"],
        dates=["2026-11-16"],
        speed=0,
        publish=lambda t, k, r: emitted2.append((t, k, r)),
        from_ts_us=1794812400000000,
        to_ts_us=1794812405000000,
        stats=stats,
    )
    assert manifest2["count"] == 2
    assert manifest2["skipped_bad_rows"] == 1
    assert manifest2["from_ts_us"] == 1794812400000000
    assert manifest2["to_ts_us"] == 1794812405000000
    assert generate_run_id().startswith("r-")


def test_per_stream_seq_subscription_errors_and_captured_eth():
    b_col, b_pub = _collector(
        BinanceCollector, {"ws_url": "wss://stream.binance.com:9443/stream"}, ["BTCUSDT", "ETHUSDT"]
    )
    for sym, tid in [("BTCUSDT", 1), ("ETHUSDT", 10), ("BTCUSDT", 2), ("ETHUSDT", 11)]:
        assert b_col.handle_raw(
            json.dumps(
                {
                    "stream": f"{sym.lower()}@trade",
                    "data": {
                        "e": "trade",
                        "s": sym,
                        "t": tid,
                        "p": "1",
                        "q": "1",
                        "T": 1794812400121,
                        "m": False,
                    },
                }
            ),
            "b-seq",
        )
    btc_seqs = [e["seq"] for _, k, e in b_pub if k == "BTCUSDT"]
    eth_seqs = [e["seq"] for _, k, e in b_pub if k == "ETHUSDT"]
    assert btc_seqs == [0, 1]
    assert eth_seqs == [0, 1]

    with pytest.raises(SubscriptionError):
        OkxCollector({"ws_url": "x"}, ["BTC-USDT"], lambda *_: None, "t").handle_raw(
            json.dumps({"event": "error", "code": "60012", "msg": "invalid request"}), "o-err"
        )
    with pytest.raises(SubscriptionError):
        CoinbaseCollector({"ws_url": "x"}, ["BTC-USD"], lambda *_: None, "t").handle_raw(
            json.dumps({"type": "error", "message": "Failed to subscribe", "reason": "bad"}),
            "c-err",
        )
    with pytest.raises(SubscriptionError):
        KrakenCollector({"ws_url": "x"}, ["BTC/USD"], lambda *_: None, "t").handle_raw(
            json.dumps({"method": "subscribe", "success": False, "error": "Invalid symbol"}),
            "k-err",
        )
    with pytest.raises(SubscriptionError):
        EthRpcCollector(
            {"ws_url": "x"}, ["0xdac17f958d2ee523a2206206994597c13d831ec7"], lambda *_: None, "t"
        ).handle_raw(
            json.dumps({"jsonrpc": "2.0", "id": 1, "error": {"code": -32602, "message": "bad"}}),
            "e-err",
        )

    # Captured eth_rpc.jsonl validates end-to-end
    cap_eth = contracts_dir() / "samples" / "captured" / "eth_rpc.jsonl"
    eth_col, eth_pub = _collector(
        EthRpcCollector,
        {"ws_url": "wss://ethereum-rpc.publicnode.com"},
        [
            "0xdac17f958d2ee523a2206206994597c13d831ec7",
            "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
            "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",
        ],
        topic_override="raw.eth.transfers.v1",
    )
    for line in cap_eth.read_text(encoding="utf-8").splitlines():
        if line.strip():
            eth_col.handle_raw(line, "eth-cap")
    assert len(eth_pub) >= 5
    for _, _, env in eth_pub:
        validate(env, "raw_envelope.v1")


def test_run_forever_backoff_clean_close_sub_error_and_watchlist_fallback(monkeypatch):
    cfg = load_config()
    _, cb_syms, _ = _resolve_target("coinbase", cfg, None)
    _, kr_syms, _ = _resolve_target("kraken", cfg, None)
    assert "BTC-USD" in cb_syms and "ETH-USD" in cb_syms
    assert "BTC/USD" in kr_syms and "ETH/USD" in kr_syms

    sessions = [
        [json.dumps({"event": "error", "code": "60012", "msg": "bad"})],  # SubscriptionError
        [],  # clean close with 0 messages
        [
            json.dumps(
                {
                    "arg": {"channel": "trades", "instId": "BTC-USDT"},
                    "data": [{"tradeId": "1", "count": "1"}],
                }
            )
        ],
    ]
    recorded_sleeps: list[float] = []

    class FakeWS:
        def __init__(self, frames: list[str]) -> None:
            self._frames = list(frames)
            self.sent: list[str] = []

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def send(self, msg: str) -> None:
            self.sent.append(msg)

        def __aiter__(self):
            return self

        async def __anext__(self) -> str:
            if not self._frames:
                raise StopAsyncIteration
            return self._frames.pop(0)

    def fake_connect(_url, **_kwargs):
        frames = sessions.pop(0) if sessions else []
        return FakeWS(frames)

    monkeypatch.setitem(sys.modules, "websockets", types.SimpleNamespace(connect=fake_connect))

    published = []

    async def async_sink(t, k, e):
        await asyncio.sleep(0)
        published.append((t, k, e))

    col = OkxCollector(
        {"ws_url": "wss://ws.okx.com/ws/v5/public"}, ["BTC-USDT"], async_sink, "raw.trades.okx.v1"
    )

    orig_sleep = asyncio.sleep

    async def fake_sleep(delay: float) -> None:
        if delay == 0 or delay == 20:
            await orig_sleep(0)
            return
        recorded_sleeps.append(delay)
        if len(recorded_sleeps) >= 3:
            raise asyncio.CancelledError

    monkeypatch.setattr("collectors.base.asyncio.sleep", fake_sleep)
    sub_before = RECONNECTS.labels("okx", "SubscriptionError")._value.get()
    closed_before = RECONNECTS.labels("okx", "closed")._value.get()

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(col.run_forever())

    assert len(published) == 1
    assert RECONNECTS.labels("okx", "SubscriptionError")._value.get() - sub_before == 1
    assert RECONNECTS.labels("okx", "closed")._value.get() - closed_before == 2
    # First sleep ~1.0-1.5 (sub error), second sleep ~2.0-3.0 (backoff doubled, NOT reset),
    # third sleep ~1.0-1.5 (reset because data_count > 0!)
    assert 1.0 <= recorded_sleeps[0] <= 1.5
    assert 2.0 <= recorded_sleeps[1] <= 3.0
    assert 1.0 <= recorded_sleeps[2] <= 1.5


def test_archiver_flush_error_does_not_clear_buffers(tmp_path):
    class FailingS3:
        def put_object(self, **_kwargs):
            raise RuntimeError("S3 down")

    arch = BronzeArchiver(s3_client=FailingS3())
    arch.ingest_record(
        "canonical.trades.v1",
        0,
        json.dumps({"event_ts_us": 1794812400121000, "symbol": "BTC-USDT"}).encode("utf-8"),
        offset=10,
    )
    err_before = ARCHIVER_ERRORS.labels("canonical.trades.v1")._value.get()
    with pytest.raises(RuntimeError, match="S3 down"):
        arch.flush_all()
    assert ARCHIVER_ERRORS.labels("canonical.trades.v1")._value.get() - err_before == 1
    assert len(arch._buffers) == 1
