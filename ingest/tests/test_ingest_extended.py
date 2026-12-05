from pathlib import Path

from archiver.bronze_sink import build_bronze_s3_key, extract_record_ts_us, format_jsonl_payload
from collectors.binance_depth import BinanceDepthCollector
from cryptoguard_common.contracts import validate
from replay.binance_vision import iter_zip_rows, to_canonical
from replay.download_binance_vision import build_trade_zip_url, iter_dates, parse_checksum_text
from replay.replay_binance_vision import discover_local_files, iter_trades_from_file, parse_time_bound
from replay.synthetic_pump import PumpScenarioConfig, write_synthetic_pump_file


def test_binance_depth_collector():
    published = []
    c = BinanceDepthCollector(
        {"ws_url": "wss://stream.binance.com:9443/stream"},
        ["BTCUSDT"],
        lambda t, k, e: published.append((t, k, e)),
        "raw.depth.binance.v1",
    )
    assert c.url().endswith("?streams=btcusdt@depth20@1000ms")
    frame = {"stream": "btcusdt@depth20@1000ms", "data": {"lastUpdateId": 123, "bids": [["1", "2"]], "asks": []}}
    assert c.handle_raw(__import__("json").dumps(frame), "d-1", 0)
    assert published[0][1] == "BTCUSDT"
    validate(published[0][2], "raw_envelope.v1")


def test_bronze_sink_helpers():
    ts = extract_record_ts_us(b'{"event_ts_us": 1794812400121000}', 0)
    assert ts == 1794812400121000
    key = build_bronze_s3_key("raw.trades.binance.v1", ts, 0, 1794812460000000)
    assert key.startswith("bronze/kafka/raw.trades.binance.v1/date=2026-11-16/hour=07/")
    payload = format_jsonl_payload([b'{"a": 1}\n', b'{"b": 2}'])
    assert payload == b'{"a": 1}\n{"b": 2}\n'


def test_synthetic_pump_and_replay_roundtrip(tmp_path: Path):
    out_zip = tmp_path / "BTCUSDT-trades-2026-11-16.zip"
    cfg = PumpScenarioConfig(symbol="BTCUSDT", baseline_minutes=1, pump_minutes=1, dump_minutes=1, baseline_trades_per_min=2)
    count = write_synthetic_pump_file(out_zip, cfg)
    assert count > 0
    files = discover_local_files([tmp_path])
    assert files == [out_zip]
    records = list(iter_trades_from_file(out_zip, run_id="r-test"))
    assert len(records) == count
    validate(records[0][2], "canonical_trade.v1")
    assert records[0][2]["replay_run_id"] == "r-test"

    rows = list(iter_zip_rows(out_zip.read_bytes()))
    canon = list(to_canonical(iter(rows[:2]), "BTCUSDT", "r-test"))
    validate(canon[0], "canonical_trade.v1")


def test_download_helpers():
    assert iter_dates("2026-11-01", "2026-11-03") == ["2026-11-01", "2026-11-02", "2026-11-03"]
    assert build_trade_zip_url("btcusdt", "2026-11-01").endswith("/BTCUSDT/BTCUSDT-trades-2026-11-01.zip")
    assert parse_checksum_text("a" * 64 + "  file.zip") == "a" * 64
    assert parse_time_bound("2026-11-16T07:00:00Z") == 1794812400000000
