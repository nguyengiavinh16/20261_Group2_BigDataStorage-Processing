"""DET-04/07/08. Test against a separate R2 checkout or git archive.

Set CG_DETECTOR_TEST_R2_ROOT to a trusted snapshot containing ingest/src,
streaming/normalizer/src, config and contracts (including samples/captured).
Set CG_DETECTOR_TEST_ARCHIVE to the cached GTO demo for the replay check.
Optionally set CG_DETECTOR_TEST_R2_EXPORT to a JSON file for the bounded
Flink run. Only the two-venue trades from the gap-free pass are exported.
For Kafka parity, set CG_DETECTOR_TEST_R2_KAFKA=1, CG_DETECTOR_TEST_KAFKA,
CG_DETECTOR_TEST_REDIS_URL and CG_FLINK_JARS. Use disposable local services
with empty Redis. This fourth test creates its own temporary trade file.
Run pytest -m integration -s streaming/detector/tests/test_r2_handoff.py.
"""

import json
import os
import subprocess
import sys
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic, validate
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.timeutil import epoch_to_us, floor_to_window, now_us, us_to_iso
from detector.demo import _run_once, equivalence_key
from detector.historical_data import MINUTE_US, event_catalog, load_historical_data
from detector.inflow_simulation import sample, simulation_inputs
from detector.multibranch import minute_inputs, v2_settings
from detector.offline_replay import replay_alerts, replay_features, replay_records
from detector.onchain import InflowBook, InflowWindow
from detector.source import kafka_source_options
from detector.validation import SourceRecord, trade_dedup_key, validate_trade
from detector.window_data import TradeWindow


@pytest.mark.integration
@pytest.mark.parametrize("scenario", ["market", "onchain", "replay"])
def test_r2_handoff(scenario):
    if scenario == "replay" and not os.getenv("CG_DETECTOR_TEST_ARCHIVE"):
        pytest.skip("Set CG_DETECTOR_TEST_ARCHIVE to the cached GTO demo")
    _run_r2(scenario)


def _run_r2(scenario):
    root = os.getenv("CG_DETECTOR_TEST_R2_ROOT")
    if not root:
        pytest.skip("Set CG_DETECTOR_TEST_R2_ROOT to a trusted R2 checkout")
    # Other tests may already have imported the local R2 stubs and registered
    # Prometheus counters. Isolate both imports and reference-data caches.
    r2 = Path(root).resolve()
    r3 = Path(__file__).resolve().parents[3]
    paths = [
        r2 / "ingest/src",
        r2 / "streaming/normalizer/src",
        r3 / "streaming/detector/src",
        r3 / "libs/common/src",
    ]
    subprocess.run(
        [sys.executable, "-B", __file__, scenario],
        env=os.environ | {"CG_ROOT": str(r2), "PYTHONPATH": os.pathsep.join(map(str, paths))},
        check=True,
    )


@pytest.mark.integration
def test_r2_kafka_replay(monkeypatch, tmp_path):
    kafka = os.getenv("CG_DETECTOR_TEST_KAFKA")
    redis = os.getenv("CG_DETECTOR_TEST_REDIS_URL")
    if os.getenv("CG_DETECTOR_TEST_R2_KAFKA") != "1" or not kafka:
        pytest.skip("Set CG_DETECTOR_TEST_R2_KAFKA=1 and CG_DETECTOR_TEST_KAFKA")
    if not redis or not os.getenv("CG_FLINK_JARS"):
        pytest.skip("Needs a disposable replay Redis and the Flink Kafka connector")

    export = tmp_path / "market.json"
    monkeypatch.setenv("CG_DETECTOR_TEST_R2_EXPORT", str(export))
    _run_r2("market")
    trades = json.loads(export.read_text(encoding="utf-8"))
    assert len(trades) == len({row["event_id"] for row in trades}) == 235
    for trade in trades:
        validate(trade, "canonical_trade.v1")
        assert trade.get("replay_run_id") is None

    monkeypatch.setenv("CG_KAFKA__BOOTSTRAP_SERVERS", kafka)
    monkeypatch.setenv("CG_REDIS__REPLAY_URL", redis)
    monkeypatch.setenv("CG_DETECTOR__PIPELINE", "v2")
    monkeypatch.setenv("CG_DETECTOR__V2__CROSS", "true")
    monkeypatch.setenv("CG_DETECTOR__V2__WASH", "true")
    config = load_config("local")
    data = {"trades": trades, "snapshots": {}}
    expected = replay_records(data, config["detector"], "reference")
    summary, actual = _run_once(config, data, speed=0)
    print("R2 two-venue replay", json.dumps(summary), flush=True)
    assert (summary["trades"], summary["features"], summary["alerts"]) == (235, 6, 0)
    for kind, schema in (("features", "symbol_features_1m.v1"), ("alerts", "alert.v1")):
        assert equivalence_key(actual[kind]) == equivalence_key(expected[kind], offline=True)
        for message in actual[kind]:
            validate(message["record"], schema)
            assert message["record"]["replay_run_id"] == summary["run_id"]


def _capture(collector):
    path = contracts_dir() / "samples/captured" / f"{collector.source}.jsonl"
    for line in path.read_text(encoding="utf-8").splitlines():
        record = collector.process_raw(line, collector.source)
        if record:
            validate(record[2], "raw_envelope.v1")
            yield record


def _market():
    from collectors.binance import BinanceCollector
    from collectors.okx import OkxCollector
    from normalizer.job import CANONICAL_TRADES_TOPIC, NormalizerPipeline, encode_kafka_record

    cfg = load_config("local", env={})
    assert kafka_source_options(cfg, "live")["topic"] == CANONICAL_TRADES_TOPIC
    pipe = NormalizerPipeline()
    windows = defaultdict(list)
    frames = defaultdict(list)
    for cls in (BinanceCollector, OkxCollector):
        raw = topic(f"raw.trades.{cls.source}.v1")["name"]
        feed = cls(cfg["exchanges"][cls.source], [], None, raw)
        for name, key, env in _capture(feed):
            assert key == env["native_symbol"]
            frames[cls.source, key].append(env)
            trades, errors = pipe.process_trade_raw(json.dumps(env), source_topic=name, key=key)
            assert not errors
            payload = env["payload"]["data"]
            times = [payload["T"]] if cls.source == "binance" else [x["ts"] for x in payload]
            for trade, timestamp in zip(trades, times, strict=True):
                k, value = encode_kafka_record(trade, CANONICAL_TRADES_TOPIC)
                record = SourceRecord(k.encode(), value.encode(), CANONICAL_TRADES_TOPIC, 0, 0)
                row = validate_trade(record, "live").trade
                assert row["event_ts_us"] == epoch_to_us(timestamp)
                assert row["quote_qty_usd"] == row["quote_qty"] > 0
                assert row["ingest_ts_us"] == env["ingest_ts_us"]
                windows[row["symbol"], floor_to_window(row["event_ts_us"], 60)].append(row)

    assert windows and pipe.stats.gaps_detected == 0
    settings = v2_settings(cfg["detector"] | {"pipeline": "v2", "v2": {"cross": True}})
    for (symbol, start), rows in windows.items():
        window = TradeWindow(symbol, None, start, start + MINUTE_US, tuple(rows), ())
        counts = Counter(row["exchange"] for row in rows)
        assert set(counts) == {"binance", "okx"}
        counts["ALL"] = len(rows)
        for feature, minute in minute_inputs(window, now_us(), settings):
            validate(feature, "symbol_features_1m.v1")
            venue = feature["exchange"]
            assert counts.pop(venue) == feature["trade_count"]
            if venue != "ALL":
                assert {p["exchange"] for p in minute.peers} == {"binance", "okx", "ALL"}
        assert not counts
        print(symbol, start, len(rows), "trades")

    # Drop one frame in a second pass. ING-09 observes the loss internally.
    # The canonical values on either side are identical to the gap-free run.
    gap = NormalizerPipeline()
    stream = next(v for (source, _), v in frames.items() if source == "binance")
    for env in (stream[0], stream[2]):
        trades, errors = gap.process_trade_raw(json.dumps(env))
        assert trades and not errors
        for row in trades:
            validate(row, "canonical_trade.v1")
            assert row in windows[row["symbol"], floor_to_window(row["event_ts_us"], 60)]
    assert gap.stats.seq_gaps_detected == 1
    if export := os.getenv("CG_DETECTOR_TEST_R2_EXPORT"):
        trades = [row for rows in windows.values() for row in rows]
        trades.sort(key=lambda row: (row["event_ts_us"], row["event_id"]))
        Path(export).write_text(json.dumps(trades, allow_nan=False), encoding="utf-8")


def _onchain():
    from collectors.eth_rpc import EthRpcCollector
    from normalizer.job import (
        CANONICAL_ONCHAIN_TOPIC,
        RAW_ETH_TOPIC,
        NormalizerPipeline,
        encode_kafka_record,
    )

    cfg = load_config("local", env={})["ethereum"]
    feed = EthRpcCollector(cfg, [], None, RAW_ETH_TOPIC)
    pipe = NormalizerPipeline(required_confirmations=cfg["confirmations"])

    def process(frame):
        name, key, env = frame
        validate(env, "raw_envelope.v1")
        rows, errors = pipe.process_onchain_raw(json.dumps(env), source_topic=name, key=key)
        assert not errors
        for row in rows:
            k, value = encode_kafka_record(row, CANONICAL_ONCHAIN_TOPIC)
            transfer = json.loads(value)
            validate(transfer, "onchain_transfer.v1")
            assert k == transfer["token_address"]
            yield k, transfer

    frames = list(_capture(feed))
    pending = [item for frame in frames for item in process(frame)]
    assert pending and all(row["status"] == "pending" for _, row in pending)
    head = next(env["payload"] for _, _, env in frames if env["channel"] == "new_head")
    block = head["params"]["result"]
    timestamp = epoch_to_us(int(block["timestamp"], 16))
    assert all(row["block_ts_us"] == timestamp for _, row in pending)

    # The capture ends in one block. Simulate only a later head and a reorg,
    # leaving log parsing, promotion and retraction to R2.
    block["number"] = hex(int(block["number"], 16) + cfg["confirmations"] - 1)
    block.pop("timestamp")  # Only the captured block supplies the event time.
    confirmed = list(process(feed.process_raw(json.dumps(head), feed.source)))
    assert {r["event_id"] for _, r in confirmed} == {r["event_id"] for _, r in pending}
    assert all(row["status"] == "confirmed" for _, row in confirmed)
    assert all(row["block_ts_us"] == timestamp for _, row in confirmed)
    tx = next(row for _, row in confirmed if row["amount_usd"])
    removed = next(
        env["payload"]
        for _, _, env in frames
        if env["channel"] == "transfer_log"
        and env["payload"]["params"]["result"]["transactionHash"] == tx["tx_hash"]
        and int(env["payload"]["params"]["result"]["logIndex"], 16) == tx["log_index"]
    )
    removed["params"]["result"]["removed"] = True
    [retraction] = process(feed.process_raw(json.dumps(removed), feed.source))
    assert retraction[1]["event_id"] == tx["event_id"]
    assert retraction[1]["status"] == "retracted"

    # Only this sender and recipient get a synthetic risk / exchange mapping.
    decision = now_us()
    wallet = sample("wallet_risk") | {
        "address": tx["from_address"],
        "as_of_date": us_to_iso(decision)[:10],
        "computed_at_ts_us": decision,
    }
    validate(wallet, "wallet_risk.v1")
    wallets = {
        f"exchange_wallet:{tx['to_address']}": "binance",
        f"wallet_risk:{tx['from_address']}": json.dumps(wallet),
    }
    window = InflowWindow(simulation_inputs()[1].settings, timestamp + MINUTE_US, decision)
    book = InflowBook(window)
    for item in pending + confirmed:
        book.observe(item, wallets.get)
    assert book.counts["pending"] == len(pending)
    assert book.totals["binance"] == Decimal(str(tx["amount_usd"]))
    book.observe(retraction, wallets.get)
    assert book.totals["binance"] == 0
    print("ETH capture and simulated updates", book.counts)


def _replay():
    from replay import binance_vision as replay

    cfg = load_config("local", env={})
    detector = cfg["detector"] | {"pipeline": "v2"}
    cache = Path(os.environ["CG_DETECTOR_TEST_ARCHIVE"])
    event = event_catalog()["GTO"]
    data = load_historical_data(cache, cfg["data_budget"], event, cache_only=True)
    dates = [str(event.control_day), str(event.event_day)]
    native = event.symbol.replace("-", "")
    run = replay.generate_run_id()
    stats, rows = {}, []
    target_topic = kafka_source_options(cfg, "replay")["topic"]

    def publish(name, key, trade):
        assert name == target_topic
        record = SourceRecord(key.encode(), json.dumps(trade).encode(), name, 0, len(rows))
        validated = validate_trade(record, "replay")
        expected = data["trades"][len(rows)]
        assert trade_dedup_key(validated) == (run, expected["event_id"])
        for field in ("event_ts_us", "symbol", "price", "qty", "quote_qty", "taker_side"):
            assert validated.trade[field] == expected[field]
        rows.append(validated.trade)

    streams = [
        replay.to_canonical(
            replay.iter_zip_rows(cache / f"{native}-trades-{day}.zip"), native, run, stats=stats
        )
        for day in dates
    ]
    manifest = replay.replay_trades(
        streams, run_id=run, symbols=[native], dates=dates, publish=publish, speed=0, stats=stats
    )
    assert manifest["count"] == len(rows) == len(data["trades"]) > 0
    assert manifest["skipped_bad_rows"] == manifest["delivery_errors"] == 0
    assert all(row["quote_qty_usd"] is None for row in rows)
    features = replay_features(data | {"trades": rows}, detector, run)
    assert features and all(f.feature["volume_z"] is None for f in features)
    assert replay_alerts(features, detector) == []
    reference = replay_features(data, detector, run)
    assert len(features) == len(reference)
    assert all(f.feature["volume_z"] is not None for f in reference)
    print(event.symbol, len(rows), "trades,", len(features), "windows unscored without FX")


if __name__ == "__main__":
    {"market": _market, "onchain": _onchain, "replay": _replay}[sys.argv[1]]()
