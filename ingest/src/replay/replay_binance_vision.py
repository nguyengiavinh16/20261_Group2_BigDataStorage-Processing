"""Replay data.binance.vision trades into replay.canonical.trades.v1 (ING-07)."""

from __future__ import annotations

import argparse
import csv
import heapq
import io
import json
import os
import re
import tempfile
import time
import zipfile
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

from cryptoguard_common.binance_vision import trade_row_to_canonical
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import replay_topic
from cryptoguard_common.kafka_io import make_producer, produce_json
from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import epoch_to_us, iso_to_us, now_us

_SYMBOL_IN_PATH_RE = re.compile(r"symbol=([A-Za-z0-9]+)", re.IGNORECASE)
_SYMBOL_IN_FILENAME_RE = re.compile(r"^([A-Za-z0-9]+)-trades-\d{4}-\d{2}-\d{2}", re.IGNORECASE)


def parse_time_bound(raw: str | None) -> int | None:
    if not raw:
        return None
    text = raw.strip()
    if text.isdigit():
        return epoch_to_us(text)
    return iso_to_us(text)


def infer_symbol_from_path(path: Path, explicit_symbol: str | None = None) -> str:
    if explicit_symbol:
        return explicit_symbol.strip().upper()
    m_dir = _SYMBOL_IN_PATH_RE.search(str(path))
    if m_dir:
        return m_dir.group(1).upper()
    m_name = _SYMBOL_IN_FILENAME_RE.match(path.name)
    if m_name:
        return m_name.group(1).upper()
    raise ValueError(f"Cannot infer native symbol from path '{path}'; pass --symbol")


def iter_trades_from_text_stream(
    text_stream: io.TextIOBase | Iterator[str],
    native_symbol: str,
    run_id: str,
    *,
    from_us: int | None = None,
    to_us: int | None = None,
) -> Iterator[tuple[int, int, dict[str, Any]]]:
    sym = native_symbol.upper()
    for row in csv.reader(text_stream):
        if not row or not row[0].strip().isdigit():
            continue
        rec = trade_row_to_canonical(row, sym, ingest_ts_us=now_us(), replay_run_id=run_id)
        ts_us = rec["event_ts_us"]
        if from_us is not None and ts_us < from_us:
            continue
        if to_us is not None and ts_us > to_us:
            continue
        yield ts_us, int(row[0].strip()), rec


def iter_trades_from_file(
    path: Path,
    run_id: str,
    *,
    explicit_symbol: str | None = None,
    from_us: int | None = None,
    to_us: int | None = None,
) -> Iterator[tuple[int, int, dict[str, Any]]]:
    sym = infer_symbol_from_path(path, explicit_symbol)
    if path.suffix.lower() == ".zip":
        with zipfile.ZipFile(path, "r") as zf:
            for name in sorted(n for n in zf.namelist() if n.lower().endswith(".csv")):
                with zf.open(name, "r") as raw_member:
                    wrapper = io.TextIOWrapper(raw_member, encoding="utf-8")
                    yield from iter_trades_from_text_stream(
                        wrapper, sym, run_id, from_us=from_us, to_us=to_us
                    )
    else:
        with path.open("r", encoding="utf-8", newline="") as fh:
            yield from iter_trades_from_text_stream(fh, sym, run_id, from_us=from_us, to_us=to_us)


def discover_local_files(inputs: Sequence[str | Path]) -> list[Path]:
    found: list[Path] = []
    for raw in inputs:
        p = Path(raw)
        if p.is_file():
            found.append(p)
        elif p.is_dir():
            for ext in ("*.zip", "*.csv"):
                found.extend(sorted(p.rglob(ext)))
        else:
            raise FileNotFoundError(f"Input path not found: {p}")
    unique: list[Path] = []
    seen: set[Path] = set()
    for p in sorted(found):
        resolved = p.resolve()
        if resolved not in seen:
            seen.add(resolved)
            unique.append(p)
    return unique


def download_minio_files_to_temp(
    symbols: Sequence[str],
    dates: Sequence[str],
    temp_dir: Path,
    cfg: dict[str, Any] | None = None,
) -> list[Path]:
    import boto3

    cfg = cfg or load_config()
    scfg = cfg.get("storage", {})
    bucket = scfg.get("bucket", "cg-lake")
    bronze_prefix = scfg.get("bronze_prefix", "bronze").strip("/")
    s3 = boto3.client(
        "s3",
        endpoint_url=scfg.get("endpoint", "http://localhost:30900"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID")
        or os.environ.get("S3_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY")
        or os.environ.get("S3_SECRET_KEY", "minioadmin"),
        region_name=scfg.get("region", "us-east-1"),
    )
    local_files: list[Path] = []
    for sym in symbols:
        sym_up = sym.upper()
        for day_str in dates:
            prefixes = [
                f"{bronze_prefix}/binance_vision/spot/trades/{sym_up}/{day_str}",
                f"{bronze_prefix}/binance_vision/trades/symbol={sym_up}/date={day_str}/",
            ]
            for prefix in prefixes:
                resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
                for obj in resp.get("Contents", []):
                    key: str = obj["Key"]
                    if not (key.lower().endswith(".zip") or key.lower().endswith(".csv")):
                        continue
                    target_dir = temp_dir / f"symbol={sym_up}" / f"date={day_str}"
                    target_dir.mkdir(parents=True, exist_ok=True)
                    target_file = target_dir / Path(key).name
                    s3.download_file(bucket, key, str(target_file))
                    local_files.append(target_file)
    return sorted(local_files)


def merge_replay_streams(
    files: Sequence[Path],
    run_id: str,
    *,
    explicit_symbol: str | None = None,
    from_us: int | None = None,
    to_us: int | None = None,
) -> Iterator[tuple[int, int, dict[str, Any]]]:
    streams = [
        iter_trades_from_file(
            path, run_id, explicit_symbol=explicit_symbol, from_us=from_us, to_us=to_us
        )
        for path in files
    ]
    return heapq.merge(*streams, key=lambda item: (item[0], item[1]))


def run_replay(
    files: Sequence[Path],
    run_id: str,
    *,
    explicit_symbol: str | None = None,
    speed: float = 0.0,
    from_us: int | None = None,
    to_us: int | None = None,
    stdout_mode: bool = False,
    limit: int | None = None,
    max_sleep_s: float = 5.0,
    manifest_out: Path | None = None,
) -> dict[str, Any]:
    log = get_logger("replay.binance_vision")
    cfg = load_config()
    out_topic = replay_topic("canonical.trades.v1", prefix=cfg["replay"]["topic_prefix"])
    producer = None if stdout_mode else make_producer(cfg=cfg)

    merged = merge_replay_streams(
        files, run_id, explicit_symbol=explicit_symbol, from_us=from_us, to_us=to_us
    )
    first_event_us: int | None = None
    last_event_us: int | None = None
    wall_start = 0.0
    total_sent = 0
    symbols_seen: set[str] = set()

    try:
        for ts_us, _tid, rec in merged:
            if first_event_us is None:
                first_event_us = ts_us
                wall_start = time.monotonic()
            last_event_us = ts_us
            symbols_seen.add(rec["symbol"])

            if speed > 0:
                target_elapsed_s = (ts_us - first_event_us) / 1_000_000.0 / speed
                wait_s = target_elapsed_s - (time.monotonic() - wall_start)
                if wait_s > 0.002:
                    if wait_s > max_sleep_s:
                        wall_start -= wait_s - max_sleep_s
                        wait_s = max_sleep_s
                    time.sleep(wait_s)

            if stdout_mode:
                print(json.dumps(rec, ensure_ascii=False), flush=True)
            else:
                produce_json(producer, out_topic, value=rec, key=rec["symbol"])

            total_sent += 1
            if limit is not None and total_sent >= limit:
                break
    finally:
        if producer is not None:
            producer.flush(15.0)

    manifest = {
        "run_id": run_id,
        "topic": out_topic,
        "count": total_sent,
        "symbols": sorted(symbols_seen),
        "speed": speed,
        "first_event_ts_us": first_event_us,
        "last_event_ts_us": last_event_us,
    }
    if manifest_out is not None:
        manifest_out.parent.mkdir(parents=True, exist_ok=True)
        manifest_out.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    log.info("replay complete: %s", manifest)
    return manifest


def main() -> None:
    cfg = load_config()
    parser = argparse.ArgumentParser(description="Replay Binance Vision trades into replay.canonical.trades.v1")
    parser.add_argument("--input", nargs="*", default=[])
    parser.add_argument("--minio", action="store_true")
    parser.add_argument("--symbol", action="append", default=[])
    parser.add_argument("--date", action="append", default=[])
    parser.add_argument("--speed", type=float, default=float(cfg["replay"]["speed"]))
    parser.add_argument("--run-id", default=f"r{now_us()}")
    parser.add_argument("--from", dest="from_ts", default="")
    parser.add_argument("--to", dest="to_ts", default="")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--stdout", action="store_true")
    parser.add_argument("--manifest-out", default="")
    args = parser.parse_args()

    from_us = parse_time_bound(args.from_ts)
    to_us = parse_time_bound(args.to_ts)
    explicit_symbol = args.symbol[0].upper() if len(args.symbol) == 1 and not args.minio else None
    manifest_path = Path(args.manifest_out) if args.manifest_out else None

    if args.minio:
        if not args.symbol or not args.date:
            parser.error("--minio requires --symbol and --date")
            return
        with tempfile.TemporaryDirectory(prefix="cg_replay_") as tmp:
            files = download_minio_files_to_temp(args.symbol, args.date, Path(tmp), cfg=cfg)
            run_replay(
                files,
                args.run_id,
                speed=args.speed,
                from_us=from_us,
                to_us=to_us,
                stdout_mode=args.stdout,
                limit=args.limit,
                manifest_out=manifest_path,
            )
    else:
        if not args.input:
            parser.error("Provide --input paths or --minio")
            return
        files = discover_local_files(args.input)
        run_replay(
            files,
            args.run_id,
            explicit_symbol=explicit_symbol,
            speed=args.speed,
            from_us=from_us,
            to_us=to_us,
            stdout_mode=args.stdout,
            limit=args.limit,
            manifest_out=manifest_path,
        )


if __name__ == "__main__":
    main()
