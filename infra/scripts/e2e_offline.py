"""Offline end-to-end check of the CryptoGuard flow: no Kafka, Flink, Spark or Kubernetes.

Every hop calls the same pure functions the deployed jobs call, and hands its output to the
next role in the exact wire format (JSON bytes on the registered topic names):

  1 ingest    captured exchange frames -> collectors.handle_raw -> raw_envelope.v1   (R2)
  2 normalize raw envelopes -> NormalizerPipeline -> canonical_trade.v1 + DLQ       (R2)
  3 bronze    canonical lines -> archiver key + jsonl.gz -> batch live_trade_record (R2 -> R4)
  4 detect    canonical trades -> detector.offline_replay -> features + alerts      (R3)
  5 sink      replay.* topics -> serving MongoSinkProcessor (mongomock)             (R5)
  6 api       FastAPI TestClient -> /health /alerts /cases /cases/{id}              (R5)

Inputs: contracts/samples/captured/*.jsonl (real frames, R2) and the synthetic pump-and-dump
fixture of R3 (streaming/detector/tests/fixtures/pump_dump_trades.jsonl), which is the only
input that is expected to raise alerts. Exit code 0 only when every hop passes.

Run: make e2e-offline   (or: python infra/scripts/e2e_offline.py)
"""

from __future__ import annotations

import gzip
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for sub in (
    "ingest/src",
    "streaming/normalizer/src",
    "streaming/detector/src",
    "batch/src",
    "ml/src",
    "serving/src",
    "libs/common/src",
):
    sys.path.insert(0, str(ROOT / sub))

from cryptoguard_common.config import load_config  # noqa: E402
from cryptoguard_common.contracts import topic, validate  # noqa: E402

CAPTURED = ROOT / "contracts" / "samples" / "captured"
PUMP_FIXTURE = ROOT / "streaming" / "detector" / "tests" / "fixtures" / "pump_dump_trades.jsonl"

COLLECTORS = {  # source -> (module, class, ws_url, native symbols in the captured files)
    "binance": (
        "collectors.binance",
        "BinanceCollector",
        "wss://stream.binance.com:9443/stream",
        ["BTCUSDT", "ETHUSDT"],
    ),
    "okx": (
        "collectors.okx",
        "OkxCollector",
        "wss://ws.okx.com:8443/ws/v5/public",
        ["BTC-USDT", "ETH-USDT"],
    ),
    "coinbase": (
        "collectors.coinbase",
        "CoinbaseCollector",
        "wss://ws-feed.exchange.coinbase.com",
        ["BTC-USD", "ETH-USD"],
    ),
    "kraken": (
        "collectors.kraken",
        "KrakenCollector",
        "wss://ws.kraken.com/v2",
        ["BTC/USD", "ETH/USD"],
    ),
}

results: list[tuple[str, bool, str]] = []


def check(hop: str, ok: bool, detail: str) -> bool:
    results.append((hop, ok, detail))
    return ok


def lines(path: Path) -> list[str]:
    return [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def ingest() -> list[tuple[str, str, dict]]:
    import importlib

    out: list[tuple[str, str, dict]] = []
    for source, (module, cls_name, url, symbols) in COLLECTORS.items():
        sample = CAPTURED / f"{source}.jsonl"
        if not sample.exists():
            check(f"1 ingest {source}", False, f"missing {sample.name}")
            continue
        name = topic(f"raw.trades.{source}.v1")["name"]
        published: list[tuple[str, str, dict]] = []
        cls = getattr(importlib.import_module(module), cls_name)

        def sink(t, k, e, out=published):
            out.append((t, k, e))

        collector = cls({"ws_url": url}, symbols, sink, name)
        seq = 0
        for line in lines(sample):
            if collector.handle_raw(line, f"e2e-{source}", seq):
                seq += 1
        for _, _, env in published:
            validate(env, "raw_envelope.v1")
        check(
            f"1 ingest {source}",
            bool(published),
            f"{len(lines(sample))} frames -> {len(published)} raw envelopes on {name}",
        )
        out += published
    return out


def normalize(envelopes: list[tuple[str, str, dict]]) -> list[dict]:
    from normalizer.normalize import NormalizerPipeline

    pipeline = NormalizerPipeline()
    trades, dlq = [], []
    for offset, (name, key, env) in enumerate(envelopes):
        ok, bad = pipeline.process_trade_raw(
            json.dumps(env), source_topic=name, partition=0, offset=offset, key=key
        )
        trades += ok
        dlq += bad
    for trade in trades:
        validate(trade, "canonical_trade.v1")
    sides = {t["taker_side"] for t in trades}
    check(
        "2 normalize",
        bool(trades) and not dlq,
        f"{len(envelopes)} envelopes -> {len(trades)} canonical trades, {len(dlq)} DLQ, "
        f"exchanges {sorted({t['exchange'] for t in trades})}, sides {sorted(sides)}",
    )
    return trades


def bronze(trades: list[dict]) -> None:
    from archiver.bronze_archiver import build_bronze_s3_key, format_jsonl_gz
    from cg_batch.silver import live_trade_record

    name = topic("canonical.trades.v1")["name"]
    first = trades[0]
    key = build_bronze_s3_key("bronze", name, first["event_ts_us"], 0, 0)
    blob = format_jsonl_gz([json.dumps(t) for t in trades])
    rows = [live_trade_record(line) for line in gzip.decompress(blob).decode().splitlines()]
    rejected = [r for r in rows if r.get("reject_reason")]
    expected_prefix = f"bronze/kafka/{name}/dt="
    check(
        "3 bronze -> silver",
        key.startswith(expected_prefix) and not rejected,
        f"{key} | {len(rows)} lines parsed by batch, {len(rejected)} rejected",
    )


def baseline_snapshots(trades: list[dict]) -> dict:
    """A quiet prior day for every (symbol, exchange incl. ALL, hour) the trades touch."""
    snaps = {}
    for t in trades:
        dt = datetime.fromtimestamp(t["event_ts_us"] / 1e6, tz=timezone.utc)
        as_of = (dt - timedelta(days=1)).date().isoformat()
        for exchange in (t["exchange"], "ALL"):
            snaps[f"baseline:{t['symbol']}:{exchange}:{dt.hour}"] = {
                "mean_volume_usd": 100.0,
                "std_volume_usd": 10.0,
                "n_windows": 60,
                "as_of_date": as_of,
            }
    return snaps


def detect(trades: list[dict], run_id: str, snapshots: dict, detector_cfg: dict) -> dict:
    from detector.offline_replay import replay_records

    clean = [{k: v for k, v in t.items() if k != "replay_run_id"} for t in trades]
    out = replay_records({"trades": clean, "snapshots": snapshots}, detector_cfg, run_id)
    return out


def sink(db, run_outputs: dict[str, dict]) -> None:
    from cg_serving.sink import MongoSinkProcessor
    from cg_serving.sink_logic import routes_for

    feat_topic = "replay." + topic("features.symbol_1m.v1")["name"]
    alert_topic = "replay." + topic("alerts.v1")["name"]
    routes = routes_for("replay")
    if not check(
        "5 sink routes",
        feat_topic in routes and alert_topic in routes,
        f"sink replay routes include {feat_topic}, {alert_topic}",
    ):
        return
    processor = MongoSinkProcessor(db, mode="replay")
    counts: dict[str, int] = {}
    for out in run_outputs.values():
        for item in out["features"]:
            r = processor.process_message(feat_topic, json.dumps(item["record"]))
            counts[r] = counts.get(r, 0) + 1
        for item in out["alerts"]:
            r = processor.process_message(alert_topic, json.dumps(item["record"]))
            counts[r] = counts.get(r, 0) + 1
    check(
        "5 sink", counts.get("invalid", 0) == 0 and counts.get("ok", 0) > 0, f"messages -> {counts}"
    )


def api(db, pump_run: str, expected_alerts: int) -> None:
    from fastapi import HTTPException
    from fastapi.testclient import TestClient

    from cg_serving.api import app, get_repo
    from cg_serving.repo import Repo

    def repo(mode: str = "live", replay_run_id: str | None = None):
        try:
            return Repo(db, mode=mode, run_id=replay_run_id)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    app.dependency_overrides[get_repo] = repo
    try:
        client = TestClient(app)
        health = client.get("/health").status_code
        q = {"mode": "replay", "replay_run_id": pump_run}
        alerts = client.get("/alerts", params=q | {"limit": 100})
        cases = client.get("/cases", params=q)
        items = alerts.json().get("items", []) if alerts.status_code == 200 else []
        case_items = cases.json().get("items", []) if cases.status_code == 200 else []
        detail_ok = True
        if case_items:
            cid = case_items[0]["case_id"]
            detail_ok = client.get(f"/cases/{cid}", params=q).status_code == 200
        check(
            "6 api",
            health == 200
            and alerts.status_code == 200
            and cases.status_code == 200
            and len(items) == expected_alerts
            and bool(case_items) == bool(expected_alerts)
            and detail_ok,
            f"/health {health}, /alerts {alerts.status_code} ({len(items)} items), "
            f"/cases {cases.status_code} ({len(case_items)} items), /cases/<id> "
            f"{'200' if detail_ok else 'FAIL'}",
        )
    finally:
        app.dependency_overrides.pop(get_repo, None)


def main() -> int:
    import mongomock

    cfg = load_config()
    detector_cfg = cfg["detector"]

    envelopes = ingest()
    trades = normalize(envelopes) if envelopes else []
    if trades:
        bronze(trades)

    runs = {}
    real_run, pump_run = "e2e-captured", "e2e-pump-fixture"
    if trades:
        runs[real_run] = detect(trades, real_run, {}, detector_cfg)
        f, a = len(runs[real_run]["features"]), len(runs[real_run]["alerts"])
        check(
            "4 detect captured",
            f > 0,
            f"{len(trades)} real trades -> {f} features, {a} alerts (quiet market: 0 expected)",
        )
    pump = [json.loads(line) for line in lines(PUMP_FIXTURE)]
    runs[pump_run] = detect(pump, pump_run, baseline_snapshots(pump), detector_cfg)
    pump_alerts = runs[pump_run]["alerts"]
    types = sorted({a["record"]["alert_type"] for a in pump_alerts})
    check(
        "4 detect pump fixture",
        bool(pump_alerts),
        f"{len(pump)} synthetic trades -> {len(runs[pump_run]['features'])} features, "
        f"{len(pump_alerts)} alerts {types}",
    )

    db = mongomock.MongoClient()["cryptoguard_e2e"]
    sink(db, runs)
    api(db, pump_run, len(pump_alerts))

    width = max(len(h) for h, _, _ in results)
    for hop, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {hop:<{width}}  {detail}")
    failed = [h for h, ok, _ in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} hops passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
