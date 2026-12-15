"""Replay data.binance.vision trades into replay.canonical.trades.v1 (ING-07).

    python -m replay.binance_vision --symbol BTCUSDT --date 2026-11-01 --speed 50 --run-id r20261116a

Design (keep these properties, they are what evaluation relies on):
- Input: Bronze copy of the daily zip (S3 API or --local-dir).
- Output: CanonicalTrade v1 on replay.canonical.trades.v1, key=symbol, replay_run_id set on every record.
  Live topics are never touched, so historical event-time never mixes with live watermarks.
- Ordering: strictly ascending (event_ts_us, event_id) across multiple symbols/dates via heapq.merge.
- Pacing: sleep (delta_event_time / speed); speed=0 -> as fast as possible (load test).
- Marks: prints first/last event_ts_us and count; writes a small manifest JSON (run_id, symbols, dates, speed).
"""

from __future__ import annotations

import argparse
import csv
import heapq
import io
import json
import time
import zipfile
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

from cryptoguard_common.binance_vision import trade_row_to_canonical
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import replay_topic, validate
from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import epoch_to_us, iso_to_us, now_us


def iter_zip_rows(zip_bytes: bytes) -> Iterator[list[str]]:
    """Yield CSV rows from a binance.vision daily zip (one CSV inside, no header)."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")] or zf.namelist()
        name = csv_names[0]
        with zf.open(name) as fh:
            for row in csv.reader(io.TextIOWrapper(fh, encoding="utf-8")):
                if row and row[0].strip().isdigit():  # skip a header if a future file adds one
                    yield row


def to_canonical(
    rows: Iterator[list[str]],
    native_symbol: str,
    run_id: str,
    *,
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
) -> Iterator[dict]:
    """Convert CSV rows to validated CanonicalTrade v1 dicts within [from_ts_us, to_ts_us]."""
    for row in rows:
        trade = trade_row_to_canonical(
            row, native_symbol, ingest_ts_us=now_us(), replay_run_id=run_id
        )
        validate(trade, "canonical_trade.v1")
        ev_ts = trade["event_ts_us"]
        if from_ts_us is not None and ev_ts < from_ts_us:
            continue
        if to_ts_us is not None and ev_ts > to_ts_us:
            continue
        yield trade


def parse_time_bound_us(raw: str | None) -> int | None:
    if not raw:
        return None
    text = raw.strip()
    if text.isdigit():
        return epoch_to_us(text)
    if text.endswith(("Z", "z")) and "." in text:
        try:
            return iso_to_us(text)
        except ValueError:
            return iso_to_us(text[:-1])
    return iso_to_us(text)


def bronze_trade_key(bronze_prefix: str, native_symbol: str, date_str: str) -> str:
    prefix = bronze_prefix.strip("/")
    sym = native_symbol.strip().upper()
    return f"{prefix}/binance_vision/spot/trades/{sym}/{date_str}.zip"


def make_s3_client(cfg: dict) -> Any:
    """Create S3 client lazily so local/offline runs never require boto3/botocore."""
    import boto3
    from botocore.config import Config

    st = cfg["storage"]
    kwargs: dict[str, Any] = {
        "endpoint_url": st["endpoint"],
        "region_name": st.get("region", "us-east-1"),
    }
    if st.get("access_key"):
        kwargs["aws_access_key_id"] = st["access_key"]
    if st.get("secret_key"):
        kwargs["aws_secret_access_key"] = st["secret_key"]
    if st.get("path_style", True):
        kwargs["config"] = Config(s3={"addressing_style": "path"})
    return boto3.client("s3", **kwargs)


def load_zip_bytes(
    cfg: dict,
    native_symbol: str,
    date_str: str,
    *,
    local_dir: str | Path | None = None,
    s3_client=None,
) -> bytes:
    """Load daily trades zip from local Bronze dir or S3/MinIO."""
    key = bronze_trade_key(cfg["storage"].get("bronze_prefix", "bronze"), native_symbol, date_str)
    if local_dir is not None:
        base = Path(local_dir)
        direct = base / key
        if direct.exists():
            return direct.read_bytes()
        # Fallback layout: <local_dir>/trades/symbol=SYM/date=D/SYM-trades-D.zip
        alt = base / "trades" / f"symbol={native_symbol}" / f"date={date_str}" / f"{native_symbol}-trades-{date_str}.zip"
        if alt.exists():
            return alt.read_bytes()
        raise FileNotFoundError(f"Missing replay zip at {direct} or {alt}")

    if s3_client is None:
        s3_client = make_s3_client(cfg)
    resp = s3_client.get_object(Bucket=cfg["storage"]["bucket"], Key=key)
    return resp["Body"].read()


def merge_canonical_streams(streams: Sequence[Iterator[dict]]) -> Iterator[dict]:
    """Merge multiple symbol/date iterators in ascending (event_ts_us, event_id) order."""
    return heapq.merge(*streams, key=lambda t: (t["event_ts_us"], t["event_id"]))


def produce_with_backpressure(
    producer: Any,
    topic_name: str,
    key: str,
    record: dict,
    *,
    poll_timeout: float = 0.1,
) -> None:
    """Publish a JSON record, draining producer queue via poll() when BufferError occurs."""
    payload = json.dumps(record, separators=(",", ":"))
    while True:
        try:
            producer.produce(topic_name, key=key, value=payload)
            break
        except BufferError:
            producer.poll(poll_timeout)
    producer.poll(0)


def replay_trades(
    streams: Sequence[Iterator[dict]],
    *,
    run_id: str,
    symbols: Sequence[str],
    dates: Sequence[str],
    speed: float = 50.0,
    publish=None,
    stdout_mode: bool = False,
    limit: int | None = None,
    max_sleep_s: float = 5.0,
    manifest_path: str | Path | None = None,
) -> dict:
    """Merge, pace, and publish CanonicalTrade v1 records strictly to replay.canonical.trades.v1."""
    log = get_logger("replay.binance_vision")
    target_topic = replay_topic("canonical.trades.v1")
    assert target_topic.startswith("replay."), "Replay must never publish to live topics"

    if publish is None and not stdout_mode:
        raise ValueError("Either publish callback or stdout_mode=True is required")

    first_event_ts_us: int | None = None
    last_event_ts_us: int | None = None
    wall_start = 0.0
    count = 0

    for trade in merge_canonical_streams(streams):
        if first_event_ts_us is None:
            first_event_ts_us = trade["event_ts_us"]
            wall_start = time.monotonic()

        if speed > 0:
            target_elapsed_s = (trade["event_ts_us"] - first_event_ts_us) / 1_000_000.0 / speed
            wait_s = target_elapsed_s - (time.monotonic() - wall_start)
            if wait_s > 0.002:
                time.sleep(min(wait_s, max_sleep_s))

        if stdout_mode:
            print(json.dumps(trade, ensure_ascii=False))
        else:
            publish(target_topic, trade["symbol"], trade)

        last_event_ts_us = trade["event_ts_us"]
        count += 1
        if limit is not None and count >= limit:
            break

    manifest = {
        "run_id": run_id,
        "topic": target_topic,
        "symbols": list(symbols),
        "dates": list(dates),
        "speed": speed,
        "count": count,
        "first_event_ts_us": first_event_ts_us,
        "last_event_ts_us": last_event_ts_us,
    }
    if manifest_path is not None:
        out = Path(manifest_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    log.info(
        f"replay complete run_id={run_id} count={count} "
        f"first={first_event_ts_us} last={last_event_ts_us}"
    )
    return manifest


def _kafka_publish(cfg: dict):
    from confluent_kafka import Producer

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

    def publish(topic_name: str, key: str, record: dict) -> None:
        produce_with_backpressure(producer, topic_name, key, record)

    return producer, publish


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", action="append", required=True)
    parser.add_argument("--date", action="append", required=True)
    parser.add_argument("--speed", type=float, default=None, help="default: config replay.speed")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--local-dir", type=str, default=None, help="Read Bronze zips from local dir")
    parser.add_argument("--from", dest="from_ts", type=str, default=None)
    parser.add_argument("--to", dest="to_ts", type=str, default=None)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--stdout", action="store_true")
    parser.add_argument("--manifest-out", type=str, default=None)
    args = parser.parse_args(argv)

    cfg = load_config()
    speed = float(cfg["replay"]["speed"]) if args.speed is None else args.speed
    from_ts_us = parse_time_bound_us(args.from_ts)
    to_ts_us = parse_time_bound_us(args.to_ts)

    streams: list[Iterator[dict]] = []
    for sym in args.symbol:
        for d in args.date:
            zbytes = load_zip_bytes(cfg, sym.upper(), d, local_dir=args.local_dir)
            streams.append(
                to_canonical(
                    iter_zip_rows(zbytes),
                    sym.upper(),
                    args.run_id,
                    from_ts_us=from_ts_us,
                    to_ts_us=to_ts_us,
                )
            )

    producer = None
    publish = None
    if not args.stdout:
        producer, publish = _kafka_publish(cfg)
    try:
        manifest = replay_trades(
            streams,
            run_id=args.run_id,
            symbols=[s.upper() for s in args.symbol],
            dates=args.date,
            speed=speed,
            publish=publish,
            stdout_mode=args.stdout,
            limit=args.limit,
            manifest_path=args.manifest_out,
        )
        print(json.dumps(manifest, indent=2))
    finally:
        if producer is not None:
            producer.flush(10.0)


if __name__ == "__main__":
    main()
