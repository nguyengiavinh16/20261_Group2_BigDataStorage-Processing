"""Unit tests for P2 synthetic replay injection and P4 depth/futures extensions (owner: R2)."""

from __future__ import annotations

import hashlib
import io
import json
import sys
import zipfile

import pytest

pytest.importorskip("prometheus_client")

from archiver.bronze_archiver import extract_record_ts_us  # noqa: E402
from collectors.base import GAPS, SubscriptionError  # noqa: E402
from collectors.binance_depth import BinanceDepthCollector  # noqa: E402
from collectors.futures_bronze import (  # noqa: E402
    book_depth_url,
    bronze_futures_key,
    download_dataset_to_bronze,
    enforce_data_budget,
    futures_metrics_url,
    parse_sha256_checksum,
    tardis_book25_url,
)
from collectors.main import _resolve_target  # noqa: E402
from cryptoguard_common.config import load_config  # noqa: E402
from cryptoguard_common.contracts import validate  # noqa: E402
from replay.binance_vision import (  # noqa: E402
    iter_zip_rows,
    replay_trades,
    to_canonical,
)
from replay.binance_vision import main as replay_main
from replay.book_depth import (  # noqa: E402
    iter_book_depth_snapshots,
    replay_book_depth,
    wrap_snapshot_as_raw_envelope,
)
from replay.book_depth import main as book_depth_main
from replay.synthetic import (  # noqa: E402
    SyntheticEventSpec,
    build_recall_sweep_specs,
    generate_background_trades,
    generate_pump_and_dump,
    generate_synthetic_stream,
    generate_wash_trading,
    load_specs_from_json,
    write_ground_truth,
)

BASE_TS_US = 1_767_225_600_000_000  # 2026-01-01T00:00:00Z


def _make_zip(filename: str, csv_text: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(filename, csv_text)
    return buf.getvalue()


def test_synthetic_pump_and_dump_and_validation():
    # With dump phase
    spec = SyntheticEventSpec(
        event_key="pump-case-1",
        typology="pump_and_dump",
        native_symbol="BTCUSDT",
        start_ts_us=BASE_TS_US,
        duration_seconds=60,
        base_price=100.0,
        base_trade_qty=1.0,
        intensity=2.0,
        trade_count=40,
        dump_duration_seconds=60,
        seed=7,
    )
    trades, label = generate_pump_and_dump(spec, run_id="r-syn-1")
    assert len(trades) == 60  # 40 pump + 20 dump
    for t in trades:
        validate(t, "canonical_trade.v1")
        assert t["replay_run_id"] == "r-syn-1"
    assert label["typology"] == "pump_and_dump"
    assert label["is_synthetic"] is True
    assert label["price_change_pct"] >= 19.0
    assert label["dump_drop_pct"] > 10.0

    # Without dump phase
    no_dump_spec = SyntheticEventSpec(
        event_key="pump-only",
        typology="pump_and_dump",
        native_symbol="ETHUSDT",
        start_ts_us=BASE_TS_US,
        duration_seconds=30,
        base_price=2000.0,
        intensity=1.5,
        trade_count=20,
        dump_duration_seconds=0,
    )
    trades_nd, label_nd = generate_pump_and_dump(no_dump_spec, run_id="r-syn-nd")
    assert len(trades_nd) == 20
    assert label_nd["dump_drop_pct"] == 0.0
    for t in trades_nd:
        validate(t, "canonical_trade.v1")

    # Validation rejects bad inputs
    with pytest.raises(ValueError):
        SyntheticEventSpec("bad", "spoofing", "BTCUSDT", BASE_TS_US)
    with pytest.raises(ValueError):
        SyntheticEventSpec("bad", "pump_and_dump", "NOPEUSDT", BASE_TS_US)
    with pytest.raises(ValueError):
        SyntheticEventSpec("bad", "pump_and_dump", "BTCUSDT", BASE_TS_US, intensity=0)
    with pytest.raises(ValueError):
        SyntheticEventSpec("bad", "pump_and_dump", "BTCUSDT", BASE_TS_US, taker_buy_ratio=1.5)


def test_synthetic_wash_trading_background_sweep_and_io(tmp_path):
    wash_spec = SyntheticEventSpec(
        event_key="wash-1",
        typology="wash_trading",
        native_symbol="BTCUSDT",
        start_ts_us=BASE_TS_US,
        duration_seconds=60,
        base_price=50000.0,
        base_trade_qty=1.0,
        intensity=2.0,
        trade_count=40,
        seed=11,
    )
    wash_trades, wash_label = generate_wash_trading(wash_spec, run_id="r-wash")
    assert len(wash_trades) == 40
    for t in wash_trades:
        validate(t, "canonical_trade.v1")
        assert abs(t["price"] - 50000.0) / 50000.0 <= 0.00151
        assert t["qty"] in {0.2, 1.0, 2.0, 10.0, 20.0}
    assert wash_label["taker_buy_ratio"] == 0.5

    # Background trades
    bg = generate_background_trades(
        "BTCUSDT",
        start_ts_us=BASE_TS_US,
        duration_seconds=120,
        base_price=50000.0,
        base_trade_qty=0.5,
        trades_per_minute=20,
        run_id="r-bg",
    )
    assert len(bg) == 40
    for t in bg:
        validate(t, "canonical_trade.v1")

    # 50-pump recall sweep
    sweep = build_recall_sweep_specs(
        "BTCUSDT",
        start_ts_us=BASE_TS_US,
        count=50,
        typology="pump_and_dump",
        intensities=(0.8, 1.2, 1.6, 2.0, 3.0, 5.0),
    )
    assert len(sweep) == 50
    all_trades, labels = generate_synthetic_stream(sweep, run_id="r-sweep")
    assert len(labels) == 50
    keys = [(t["event_ts_us"], t["event_id"]) for t in all_trades]
    assert keys == sorted(keys)

    # JSON & JSONL ground-truth roundtrip + spec loader
    spec_file = tmp_path / "specs.json"
    spec_file.write_text(
        json.dumps(
            [
                {
                    "event_key": "spec-a",
                    "typology": "pump_and_dump",
                    "native_symbol": "BTCUSDT",
                    "start_ts_us": BASE_TS_US,
                    "intensity": 2.5,
                    "trade_count": 10,
                }
            ]
        ),
        encoding="utf-8",
    )
    loaded = load_specs_from_json(spec_file)
    assert len(loaded) == 1 and loaded[0].event_key == "spec-a"

    gt_json = tmp_path / "gt.json"
    gt_jsonl = tmp_path / "gt.jsonl"
    write_ground_truth(labels[:3], gt_json)
    write_ground_truth(labels[:3], gt_jsonl)
    assert len(json.loads(gt_json.read_text(encoding="utf-8"))) == 3
    assert len(gt_jsonl.read_text(encoding="utf-8").splitlines()) == 3


def test_replay_inject_only_cli_and_mixed_with_real_zip(tmp_path, capsys):
    # Standalone --inject-only CLI run
    gt_out = tmp_path / "inject_gt.jsonl"
    manifest_out = tmp_path / "inject_manifest.json"
    replay_main(
        [
            "--symbol",
            "BTCUSDT",
            "--inject-only",
            "--inject-pumps",
            "10",
            "--inject-wash",
            "2",
            "--inject-background-minutes",
            "2",
            "--speed",
            "0",
            "--stdout",
            "--ground-truth-out",
            str(gt_out),
            "--manifest-out",
            str(manifest_out),
        ]
    )
    captured = capsys.readouterr().out
    assert gt_out.exists()
    assert len(gt_out.read_text(encoding="utf-8").splitlines()) == 12
    manifest = json.loads(manifest_out.read_text(encoding="utf-8"))
    assert manifest["topic"] == "replay.canonical.trades.v1"
    assert manifest["synthetic_events"] == 12
    assert manifest["count"] > 12

    # First JSONL lines must be valid CanonicalTrade v1
    first_line = captured.splitlines()[0]
    validate(json.loads(first_line), "canonical_trade.v1")

    # Mixing real zip stream + synthetic stream keeps strict ascending order on replay topic
    real_zip = _make_zip(
        "trades.csv",
        "1,90000,0.1,9000,1767225600000,False,True\n2,90010,0.2,18002,1767225720000,True,True\n",
    )
    syn_spec = SyntheticEventSpec(
        event_key="mix-1",
        typology="pump_and_dump",
        native_symbol="BTCUSDT",
        start_ts_us=1_767_225_660_000_000,
        duration_seconds=30,
        base_price=90000.0,
        intensity=2.0,
        trade_count=10,
    )
    syn_trades, syn_labels = generate_synthetic_stream([syn_spec], run_id="r-mix")
    emitted: list[tuple[str, str, dict]] = []
    mixed_manifest = replay_trades(
        [
            to_canonical(iter_zip_rows(real_zip), "BTCUSDT", "r-mix"),
            iter(syn_trades),
        ],
        run_id="r-mix",
        symbols=["BTCUSDT"],
        dates=["2026-01-01"],
        speed=0,
        publish=lambda t, k, r: emitted.append((t, k, r)),
        synthetic_labels=syn_labels,
        ground_truth_path=tmp_path / "mix_gt.json",
    )
    assert mixed_manifest["count"] == 12
    assert mixed_manifest["synthetic_events"] == 1
    assert all(t == "replay.canonical.trades.v1" for t, _, _ in emitted)
    order_keys = [(r["event_ts_us"], r["event_id"]) for _, _, r in emitted]
    assert order_keys == sorted(order_keys)


def test_binance_depth_collector_partial_diff_and_target_resolution():
    cfg = load_config()
    with pytest.raises(KeyError, match="raw.depth.binance.v1"):
        _resolve_target("binance_depth", cfg, None, require_registered_topic=True)

    src_cfg, syms, topic_name = _resolve_target(
        "binance_depth", cfg, None, require_registered_topic=False
    )
    assert topic_name == "raw.depth.binance.v1"
    assert "BTCUSDT" in syms
    assert "ws_url" in src_cfg

    # Partial snapshot mode (@depth20@1000ms): jumping lastUpdateId produces ZERO false gaps
    pub_partial = []
    c_partial = BinanceDepthCollector(
        {"ws_url": "wss://stream.binance.com:9443/stream"},
        ["BTCUSDT"],
        lambda t, k, e: pub_partial.append((t, k, e)),
        "raw.depth.binance.v1",
    )
    assert c_partial.url().endswith("?streams=btcusdt@depth20@1000ms")
    gaps_before = GAPS.labels("binance")._value.get()
    for uid in (100, 500, 2500):
        frame = {
            "stream": "btcusdt@depth20@1000ms",
            "data": {"lastUpdateId": uid, "bids": [["90000", "1.0"]], "asks": [["90001", "1.0"]]},
        }
        assert c_partial.handle_raw(json.dumps(frame), "bd-1")
    assert len(pub_partial) == 3
    assert GAPS.labels("binance")._value.get() == gaps_before
    for _, k, env in pub_partial:
        assert k == "BTCUSDT"
        assert env["channel"] == "depth"
        validate(env, "raw_envelope.v1")

    # Diff depth mode (@depth@100ms): contiguous U..u = 0 gaps, missed update = exact gap count
    pub_diff = []
    c_diff = BinanceDepthCollector(
        {"ws_url": "wss://stream.binance.com:9443/stream", "depth_stream": "depth@100ms"},
        ["ETHUSDT"],
        lambda t, k, e: pub_diff.append((t, k, e)),
        "raw.depth.binance.v1",
    )
    assert c_diff.url().endswith("?streams=ethusdt@depth@100ms")
    diff_before = GAPS.labels("binance")._value.get()
    frames = [
        {
            "e": "depthUpdate",
            "E": 1767225600000,
            "s": "ETHUSDT",
            "U": 10,
            "u": 12,
            "b": [],
            "a": [],
        },
        {
            "e": "depthUpdate",
            "E": 1767225600100,
            "s": "ETHUSDT",
            "U": 13,
            "u": 14,
            "b": [],
            "a": [],
        },
        {
            "e": "depthUpdate",
            "E": 1767225600200,
            "s": "ETHUSDT",
            "U": 18,
            "u": 19,
            "b": [],
            "a": [],
        },
    ]
    for f in frames:
        assert c_diff.handle_raw(json.dumps({"stream": "ethusdt@depth@100ms", "data": f}), "bd-2")
    # 10..12 -> 13..14 (0 gap), 14 -> 18..19 (step=2, expected 16 -> gap=3)
    assert GAPS.labels("binance")._value.get() - diff_before == 3

    with pytest.raises(SubscriptionError):
        c_diff.handle_raw(json.dumps({"code": -1003, "msg": "rate limit"}), "bd-err")


def test_futures_bronze_urls_budget_checksum_and_idempotency(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "boto3", None)
    monkeypatch.setitem(sys.modules, "botocore", None)

    assert (
        book_depth_url("btcusdt", "2025-06-01")
        == "https://data.binance.vision/data/futures/um/daily/bookDepth/BTCUSDT/BTCUSDT-bookDepth-2025-06-01.zip"
    )
    assert (
        futures_metrics_url("ETHUSDT", "2025-06-01")
        == "https://data.binance.vision/data/futures/um/daily/metrics/ETHUSDT/ETHUSDT-metrics-2025-06-01.zip"
    )
    assert (
        tardis_book25_url("binance-futures", "btcusdt", "2024-01-01")
        == "https://datasets.tardis.dev/v1/binance-futures/book_snapshot_25/2024/01/01/BTCUSDT.csv.gz"
    )
    assert (
        bronze_futures_key("bronze", "bookDepth", "BTCUSDT", "2025-06-01")
        == "bronze/binance_vision/futures_um/bookDepth/BTCUSDT/2025-06-01.zip"
    )

    cfg = {
        "storage": {"bucket": "cg-lake", "bronze_prefix": "bronze"},
        "data_budget": {"max_symbols": 2, "max_days_history": 2},
    }
    with pytest.raises(ValueError, match="max_symbols"):
        enforce_data_budget(["BTCUSDT", "ETHUSDT", "SOLUSDT"], ["2025-06-01"], cfg)
    with pytest.raises(ValueError, match="max_days_history"):
        enforce_data_budget(["BTCUSDT"], ["2025-06-01", "2025-06-02", "2025-06-03"], cfg)

    payload = b"fake-zip-bytes"
    digest = hashlib.sha256(payload).hexdigest()
    assert parse_sha256_checksum(f"{digest}  file.zip\n") == digest

    def fake_fetch(url: str) -> bytes:
        if url.endswith(".CHECKSUM"):
            return f"{digest}  BTCUSDT-bookDepth-2025-06-01.zip\n".encode()
        return payload

    res1 = download_dataset_to_bronze(
        "bookDepth",
        ["BTCUSDT"],
        ["2025-06-01"],
        cfg=cfg,
        local_dir=tmp_path,
        fetch_fn=fake_fetch,
    )
    assert res1[0]["status"] == "downloaded"
    assert res1[0]["checksum_verified"] is True

    # Idempotent skip when file exists
    res2 = download_dataset_to_bronze(
        "bookDepth",
        ["BTCUSDT"],
        ["2025-06-01"],
        cfg=cfg,
        local_dir=tmp_path,
        fetch_fn=lambda _u: (_ for _ in ()).throw(AssertionError("should not fetch")),
    )
    assert res2[0]["status"] == "skipped"

    # Bad checksum raises ValueError
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        download_dataset_to_bronze(
            "metrics",
            ["BTCUSDT"],
            ["2025-06-01"],
            cfg=cfg,
            local_dir=tmp_path,
            fetch_fn=lambda u: (
                (f"{'0' * 64}  bad.zip").encode() if u.endswith(".CHECKSUM") else payload
            ),
        )


def test_book_depth_replay_and_archiver_snapshot_ts(tmp_path):
    csv_text = (
        "timestamp,percentage,depth,notional\n"
        "2025-06-01 00:00:30,-1.0,100.0,9000000.0\n"
        "2025-06-01 00:00:30,1.0,50.0,4500000.0\n"
        "2025-06-01 00:00:30,-5.0,200.0,18000000.0\n"
        "2025-06-01 00:00:30,5.0,100.0,9000000.0\n"
        "2025-06-01 00:01:00,-1.0,20.0,1800000.0\n"
        "2025-06-01 00:01:00,1.0,80.0,7200000.0\n"
        "2025-06-01 00:01:00,not-a-pct,1.0,1.0\n"
    )
    zbytes = _make_zip("BTCUSDT-bookDepth-2025-06-01.zip.csv", csv_text)
    zdir = tmp_path / "bronze/binance_vision/futures_um/bookDepth/BTCUSDT"
    zdir.mkdir(parents=True, exist_ok=True)
    (zdir / "2025-06-01.zip").write_bytes(zbytes)

    stats: dict[str, int] = {"skipped_bad_rows": 0}
    snaps = list(iter_book_depth_snapshots(zbytes, "BTCUSDT", "bd-1", stats=stats))
    assert stats["skipped_bad_rows"] == 1
    assert len(snaps) == 2
    assert snaps[0]["bid_depth_1pct"] == 100.0
    assert snaps[0]["ask_depth_1pct"] == 50.0
    assert snaps[0]["imbalance_1pct"] == pytest.approx(50.0 / 150.0)
    assert snaps[0]["bid_depth_5pct"] == 300.0
    assert snaps[0]["ask_depth_5pct"] == 150.0

    # Envelope wrap validates against raw_envelope.v1
    env = wrap_snapshot_as_raw_envelope(snaps[0], collector_id="c1", conn_id="bd-conn", seq=0)
    validate(env, "raw_envelope.v1")
    assert env["channel"] == "depth" and env["source"] == "binance"

    # Reject non-replay topic
    with pytest.raises(ValueError, match="replay\\."):
        replay_book_depth(
            [iter(snaps)],
            run_id="bd-1",
            symbols=["BTCUSDT"],
            dates=["2025-06-01"],
            target_topic="raw.depth.binance.v1",
            stdout_mode=True,
        )

    # CLI offline run to JSONL with wrapped RawEnvelope v1
    out_jsonl = tmp_path / "bd_out.jsonl"
    manifest_out = tmp_path / "bd_manifest.json"
    book_depth_main(
        [
            "--symbol",
            "BTCUSDT",
            "--date",
            "2025-06-01",
            "--local-dir",
            str(tmp_path),
            "--speed",
            "0",
            "--wrap-envelope",
            "--output-jsonl",
            str(out_jsonl),
            "--manifest-out",
            str(manifest_out),
        ]
    )
    lines = out_jsonl.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    for line in lines:
        validate(json.loads(line), "raw_envelope.v1")
    manifest = json.loads(manifest_out.read_text(encoding="utf-8"))
    assert manifest["topic"] == "replay.raw.depth.binance.v1"
    assert manifest["count"] == 2
    assert manifest["skipped_bad_rows"] == 1

    # Archiver extracts snapshot_ts_us for partitioning
    snap_ts = 1_748_736_030_000_000
    assert extract_record_ts_us(json.dumps({"snapshot_ts_us": snap_ts}).encode(), 0) == snap_ts
