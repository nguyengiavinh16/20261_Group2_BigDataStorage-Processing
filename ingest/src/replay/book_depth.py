"""Replay Binance UM futures ``bookDepth`` daily zips in event-time order (P4, owner: R2).

Self-contained inside ``ingest/src`` (never imports ``streaming/normalizer``) so it runs inside
the ``cg-ingest`` Docker image.

# VERIFY (data.binance.vision futures/um/daily/bookDepth):
# Daily CSV columns: ``timestamp,percentage,depth,notional`` (~30s snapshots across ±1%..±5%).
# Negative percentage = bid side depth; positive percentage = ask side depth.
"""

from __future__ import annotations

import argparse
import csv
import heapq
import io
import json
import math
import socket
import tempfile
import time
import uuid
import zipfile
from collections import defaultdict
from collections.abc import Callable, Iterator, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from collectors.base import make_envelope
from collectors.futures_bronze import bronze_futures_key, make_s3_client
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger
from cryptoguard_common.reference import symbol_map
from cryptoguard_common.timeutil import epoch_to_us, iso_to_us, now_us


def generate_run_id() -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"bd-{stamp}-{uuid.uuid4().hex[:6]}"


def _parse_ts_us(raw: str) -> int:
    text = raw.strip()
    if text.isdigit():
        return epoch_to_us(text)
    if text.endswith(("Z", "z")) and "." in text:
        try:
            return iso_to_us(text)
        except ValueError:
            return iso_to_us(text[:-1])
    return iso_to_us(text.replace(" ", "T"))


def _imbalance(bid_val: float, ask_val: float) -> float | None:
    total = bid_val + ask_val
    return None if total == 0 else (bid_val - ask_val) / total


def _build_snapshot(
    native_symbol: str,
    event_ts_us: int,
    bands: list[dict[str, float]],
    *,
    run_id: str,
    ingest_ts_us: int,
) -> dict:
    info = symbol_map().get(("binance", native_symbol))
    canonical_symbol = info.symbol if info is not None else native_symbol
    base = info.base if info is not None else None
    quote = info.quote if info is not None else None
    ordered_bands = sorted(bands, key=lambda b: b["percentage"])

    bid_depth_1pct = sum(b["depth"] for b in ordered_bands if -1.0 <= b["percentage"] < 0)
    ask_depth_1pct = sum(b["depth"] for b in ordered_bands if 0 < b["percentage"] <= 1.0)
    bid_depth_5pct = sum(b["depth"] for b in ordered_bands if -5.0 <= b["percentage"] < 0)
    ask_depth_5pct = sum(b["depth"] for b in ordered_bands if 0 < b["percentage"] <= 5.0)
    bid_notional_1pct = sum(b["notional"] for b in ordered_bands if -1.0 <= b["percentage"] < 0)
    ask_notional_1pct = sum(b["notional"] for b in ordered_bands if 0 < b["percentage"] <= 1.0)
    bid_notional_5pct = sum(b["notional"] for b in ordered_bands if -5.0 <= b["percentage"] < 0)
    ask_notional_5pct = sum(b["notional"] for b in ordered_bands if 0 < b["percentage"] <= 5.0)

    return {
        "schema_version": "1.0",
        "event_id": f"binance_futures:{native_symbol}:{event_ts_us}",
        "exchange": "binance_futures",
        "symbol": canonical_symbol,
        "base": base,
        "quote": quote,
        "native_symbol": native_symbol,
        "event_ts_us": int(event_ts_us),
        "ingest_ts_us": int(ingest_ts_us),
        "bid_depth_1pct": bid_depth_1pct,
        "ask_depth_1pct": ask_depth_1pct,
        "bid_depth_5pct": bid_depth_5pct,
        "ask_depth_5pct": ask_depth_5pct,
        "bid_notional_1pct": bid_notional_1pct,
        "ask_notional_1pct": ask_notional_1pct,
        "bid_notional_5pct": bid_notional_5pct,
        "ask_notional_5pct": ask_notional_5pct,
        "imbalance_1pct": _imbalance(bid_depth_1pct, ask_depth_1pct),
        "imbalance_5pct": _imbalance(bid_depth_5pct, ask_depth_5pct),
        "bands": ordered_bands,
        "replay_run_id": run_id,
    }


def iter_book_depth_snapshots(
    zip_source: bytes | str | Path,
    native_symbol: str,
    run_id: str,
    *,
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
    stats: dict[str, int] | None = None,
) -> Iterator[dict]:
    """Stream a ``bookDepth`` daily zip and yield timestamp-ordered snapshot dicts."""
    log = get_logger("replay.book_depth")
    sym = native_symbol.strip().upper()
    target: io.BytesIO | str | Path = (
        io.BytesIO(zip_source) if isinstance(zip_source, (bytes, bytearray)) else zip_source
    )
    grouped: dict[int, list[dict[str, float]]] = defaultdict(list)

    with zipfile.ZipFile(target) as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")] or zf.namelist()
        with zf.open(csv_names[0]) as fh:
            reader = csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8"))
            for row_num, row in enumerate(reader, start=1):
                try:
                    raw_ts = row.get("timestamp")
                    if raw_ts is None or not str(raw_ts).strip():
                        raise ValueError("missing timestamp")
                    ts_us = _parse_ts_us(str(raw_ts))
                    pct = float(row["percentage"])
                    depth = float(row["depth"])
                    notional = float(row["notional"])
                    if not (
                        math.isfinite(pct) and math.isfinite(depth) and math.isfinite(notional)
                    ):
                        raise ValueError("non-finite numeric value")
                    if depth < 0 or notional < 0:
                        raise ValueError("negative depth/notional")
                except Exception as exc:  # noqa: BLE001 - isolate malformed CSV rows
                    if stats is not None:
                        stats["skipped_bad_rows"] = stats.get("skipped_bad_rows", 0) + 1
                    log.warning(f"skipping invalid bookDepth row symbol={sym} row={row_num}: {exc}")
                    continue

                if from_ts_us is not None and ts_us < from_ts_us:
                    continue
                if to_ts_us is not None and ts_us > to_ts_us:
                    continue
                grouped[ts_us].append({"percentage": pct, "depth": depth, "notional": notional})

    ingest_us = now_us()
    for ts_us in sorted(grouped):
        yield _build_snapshot(
            sym,
            ts_us,
            grouped[ts_us],
            run_id=run_id,
            ingest_ts_us=ingest_us,
        )


def wrap_snapshot_as_raw_envelope(
    snapshot: dict,
    *,
    collector_id: str,
    conn_id: str,
    seq: int,
) -> dict:
    """Wrap a ``bookDepth`` snapshot dict as a valid ``RawEnvelope v1`` message."""
    return make_envelope(
        source="binance",
        channel="depth",
        native_symbol=snapshot["native_symbol"],
        payload=snapshot,
        collector_id=collector_id,
        conn_id=conn_id,
        seq=seq,
        ingest_ts_us=snapshot["ingest_ts_us"],
        replay_run_id=snapshot.get("replay_run_id"),
    )


def _local_book_depth_path(
    local_dir: str | Path, native_symbol: str, date_str: str, key: str
) -> Path:
    base = Path(local_dir)
    direct = base / key
    if direct.exists():
        return direct
    alt = base / f"{native_symbol.upper()}-bookDepth-{date_str}.zip"
    if alt.exists():
        return alt
    raise FileNotFoundError(f"Missing bookDepth zip at {direct} or {alt}")


def resolve_book_depth_path(
    cfg: dict,
    native_symbol: str,
    date_str: str,
    *,
    tmp_dir: Path,
    local_dir: str | Path | None = None,
    s3_client: Any | None = None,
) -> Path:
    bronze_prefix = cfg["storage"].get("bronze_prefix", "bronze")
    key = bronze_futures_key(bronze_prefix, "bookDepth", native_symbol, date_str)
    if local_dir is not None:
        return _local_book_depth_path(local_dir, native_symbol, date_str, key)

    client = s3_client or make_s3_client(cfg)
    dest = tmp_dir / f"{native_symbol.upper()}-bookDepth-{date_str}.zip"
    bucket = cfg["storage"]["bucket"]
    if hasattr(client, "download_file"):
        client.download_file(bucket, key, str(dest))
        return dest

    body = client.get_object(Bucket=bucket, Key=key)["Body"]
    with dest.open("wb") as fh:
        if hasattr(body, "iter_chunks"):
            for chunk in body.iter_chunks(chunk_size=1024 * 1024):
                fh.write(chunk)
        else:
            fh.write(body.read())
    return dest


def replay_book_depth(
    streams: Sequence[Iterator[dict]],
    *,
    run_id: str,
    symbols: Sequence[str],
    dates: Sequence[str],
    speed: float = 50.0,
    target_topic: str = "replay.raw.depth.binance.v1",
    publish: Callable[[str, str, dict], None] | None = None,
    stdout_mode: bool = False,
    output_jsonl: str | Path | None = None,
    wrap_envelope: bool = False,
    limit: int | None = None,
    max_sleep_s: float = 5.0,
    manifest_path: str | Path | None = None,
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
    stats: dict[str, int] | None = None,
    flush_fn: Callable[[], int] | None = None,
    delivery_errors: int = 0,
    delivery_errors_fn: Callable[[], int] | None = None,
) -> dict:
    """Merge, pace, and emit ``bookDepth`` snapshots strictly to a ``replay.*`` topic or file."""
    if not target_topic.startswith("replay."):
        raise ValueError(f"bookDepth replay must target a replay.* topic, got {target_topic!r}")
    if publish is None and not stdout_mode and output_jsonl is None:
        raise ValueError("Provide publish callback, stdout_mode=True, or output_jsonl")

    log = get_logger("replay.book_depth")
    merged = heapq.merge(*streams, key=lambda s: (s["event_ts_us"], s["event_id"]))
    collector_id = socket.gethostname()
    conn_id = f"bd-{uuid.uuid4().hex[:8]}"
    seq_by_symbol: dict[str, int] = {}

    first_event_ts_us: int | None = None
    last_event_ts_us: int | None = None
    wall_start = 0.0
    count = 0

    out_fh = None
    if output_jsonl is not None:
        out_path = Path(output_jsonl)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_fh = out_path.open("w", encoding="utf-8")

    try:
        for snapshot in merged:
            if first_event_ts_us is None:
                first_event_ts_us = snapshot["event_ts_us"]
                wall_start = time.monotonic()

            if speed > 0:
                target_elapsed_s = (
                    (snapshot["event_ts_us"] - first_event_ts_us) / 1_000_000.0 / speed
                )
                wait_s = target_elapsed_s - (time.monotonic() - wall_start)
                if wait_s > 0.002:
                    time.sleep(min(wait_s, max_sleep_s))

            sym = snapshot["native_symbol"]
            seq = seq_by_symbol.get(sym, 0)
            seq_by_symbol[sym] = seq + 1
            record = (
                wrap_snapshot_as_raw_envelope(
                    snapshot, collector_id=collector_id, conn_id=conn_id, seq=seq
                )
                if wrap_envelope
                else snapshot
            )
            encoded = json.dumps(record, ensure_ascii=False)
            if out_fh is not None:
                out_fh.write(encoded + "\n")
            if stdout_mode:
                print(encoded)
            if publish is not None:
                publish(target_topic, sym, record)

            last_event_ts_us = snapshot["event_ts_us"]
            count += 1
            if limit is not None and count >= limit:
                break
    finally:
        if out_fh is not None:
            out_fh.close()

    unflushed = flush_fn() if flush_fn is not None else 0
    total_delivery_errors = (
        delivery_errors_fn() if delivery_errors_fn is not None else delivery_errors
    ) + max(0, int(unflushed))

    manifest = {
        "run_id": run_id,
        "topic": target_topic,
        "symbols": list(symbols),
        "dates": list(dates),
        "from_ts_us": from_ts_us,
        "to_ts_us": to_ts_us,
        "speed": speed,
        "wrap_envelope": wrap_envelope,
        "count": count,
        "skipped_bad_rows": (stats or {}).get("skipped_bad_rows", 0),
        "delivery_errors": total_delivery_errors,
        "first_event_ts_us": first_event_ts_us,
        "last_event_ts_us": last_event_ts_us,
    }
    if output_jsonl is not None:
        manifest["output_jsonl"] = str(output_jsonl)
    if manifest_path is not None:
        mp = Path(manifest_path)
        mp.parent.mkdir(parents=True, exist_ok=True)
        mp.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    log.info(
        f"bookDepth replay complete run_id={run_id} count={count} "
        f"skipped={manifest['skipped_bad_rows']} delivery_errors={total_delivery_errors}"
    )
    return manifest


def _kafka_publish(cfg: dict):
    from confluent_kafka import Producer

    log = get_logger("replay.book_depth")
    pcfg = cfg["kafka"]["producer"]
    producer = Producer(
        {
            "bootstrap.servers": cfg["kafka"]["bootstrap_servers"],
            "acks": pcfg["acks"],
            "enable.idempotence": pcfg["enable_idempotence"],
            "linger.ms": pcfg["linger_ms"],
            "compression.type": pcfg["compression_type"],
        }
    )
    delivery_errors = [0]

    def _on_delivery(err, msg) -> None:
        if err is not None:
            delivery_errors[0] += 1
            t_name = msg.topic() if msg is not None else "?"
            log.error(f"bookDepth replay delivery failed topic={t_name}: {err}")

    def publish(topic_name: str, key: str, record: dict) -> None:
        payload = json.dumps(record, separators=(",", ":"))
        while True:
            try:
                producer.produce(topic_name, key=key, value=payload, on_delivery=_on_delivery)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)

    return producer, publish, delivery_errors


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Replay Binance futures bookDepth daily zips")
    parser.add_argument("--symbol", action="append", required=True)
    parser.add_argument("--date", action="append", required=True)
    parser.add_argument("--speed", type=float, default=None)
    parser.add_argument("--run-id", default="auto")
    parser.add_argument("--local-dir", type=str, default=None)
    parser.add_argument("--from", dest="from_ts", type=str, default=None)
    parser.add_argument("--to", dest="to_ts", type=str, default=None)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--stdout", action="store_true")
    parser.add_argument("--output-jsonl", type=str, default=None)
    parser.add_argument("--wrap-envelope", action="store_true")
    parser.add_argument("--topic", type=str, default="replay.raw.depth.binance.v1")
    parser.add_argument("--manifest-out", type=str, default=None)
    args = parser.parse_args(argv)

    cfg = load_config()
    run_id = generate_run_id() if (not args.run_id or args.run_id == "auto") else args.run_id
    speed = float(cfg["replay"]["speed"]) if args.speed is None else args.speed
    from_ts_us = _parse_ts_us(args.from_ts) if args.from_ts else None
    to_ts_us = _parse_ts_us(args.to_ts) if args.to_ts else None
    stats: dict[str, int] = {"skipped_bad_rows": 0}
    upper_symbols = [s.upper() for s in args.symbol]

    producer = None
    publish = None
    delivery_errors = [0]
    if not args.stdout and args.output_jsonl is None:
        producer, publish, delivery_errors = _kafka_publish(cfg)

    with tempfile.TemporaryDirectory(prefix="cg-bookdepth-replay-") as tmp_dir:
        tmp_path = Path(tmp_dir)
        s3_client = None if args.local_dir is not None else make_s3_client(cfg)
        streams: list[Iterator[dict]] = []
        for sym in upper_symbols:
            for d in args.date:
                zpath = resolve_book_depth_path(
                    cfg, sym, d, tmp_dir=tmp_path, local_dir=args.local_dir, s3_client=s3_client
                )
                streams.append(
                    iter_book_depth_snapshots(
                        zpath,
                        sym,
                        run_id,
                        from_ts_us=from_ts_us,
                        to_ts_us=to_ts_us,
                        stats=stats,
                    )
                )

        try:
            manifest = replay_book_depth(
                streams,
                run_id=run_id,
                symbols=upper_symbols,
                dates=args.date,
                speed=speed,
                target_topic=args.topic,
                publish=publish,
                stdout_mode=args.stdout,
                output_jsonl=args.output_jsonl,
                wrap_envelope=args.wrap_envelope,
                limit=args.limit,
                manifest_path=args.manifest_out,
                from_ts_us=from_ts_us,
                to_ts_us=to_ts_us,
                stats=stats,
                flush_fn=(lambda: producer.flush(10.0)) if producer is not None else None,
                delivery_errors_fn=lambda: delivery_errors[0],
            )
            print(json.dumps(manifest, indent=2))
        finally:
            if producer is not None:
                producer.flush(10.0)


if __name__ == "__main__":
    main()
