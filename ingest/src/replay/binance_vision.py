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
import itertools
import json
import tempfile
import time
import uuid
import zipfile
from collections.abc import Callable, Iterator, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cryptoguard_common.binance_vision import trade_row_to_canonical
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import replay_topic, validate
from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import US_PER_SECOND, epoch_to_us, iso_to_us, now_us
from replay.synthetic import (
    SyntheticEventSpec,
    build_recall_sweep_specs,
    generate_background_trades,
    generate_synthetic_stream,
    load_specs_from_json,
    write_ground_truth,
)


def generate_run_id() -> str:
    """Generate a unique replay run identifier."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"r-{stamp}-{uuid.uuid4().hex[:6]}"


def iter_zip_rows(zip_source: bytes | str | Path) -> Iterator[list[str]]:
    """Yield CSV rows from a binance.vision daily zip (bytes or disk path, no full RAM load)."""
    target: io.BytesIO | str | Path = (
        io.BytesIO(zip_source) if isinstance(zip_source, (bytes, bytearray)) else zip_source
    )
    with zipfile.ZipFile(target) as zf:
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
    stats: dict[str, int] | None = None,
) -> Iterator[dict]:
    """Convert CSV rows to validated CanonicalTrade v1 dicts within [from_ts_us, to_ts_us]."""
    log = get_logger("replay.binance_vision")
    for row_num, row in enumerate(rows, start=1):
        try:
            trade = trade_row_to_canonical(
                row, native_symbol, ingest_ts_us=now_us(), replay_run_id=run_id
            )
            validate(trade, "canonical_trade.v1")
        except Exception as exc:  # noqa: BLE001 - isolate malformed CSV rows
            if stats is not None:
                stats["skipped_bad_rows"] = stats.get("skipped_bad_rows", 0) + 1
            log.warning(f"skipping invalid replay row symbol={native_symbol} row={row_num}: {exc}")
            continue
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


def _local_zip_path(local_dir: str | Path, native_symbol: str, date_str: str, key: str) -> Path:
    base = Path(local_dir)
    direct = base / key
    if direct.exists():
        return direct
    # Fallback layout: <local_dir>/trades/symbol=SYM/date=D/SYM-trades-D.zip
    alt = (
        base
        / "trades"
        / f"symbol={native_symbol}"
        / f"date={date_str}"
        / f"{native_symbol}-trades-{date_str}.zip"
    )
    if alt.exists():
        return alt
    raise FileNotFoundError(f"Missing replay zip at {direct} or {alt}")


def load_zip_bytes(
    cfg: dict,
    native_symbol: str,
    date_str: str,
    *,
    local_dir: str | Path | None = None,
    s3_client=None,
) -> bytes:
    """Load daily trades zip bytes from local Bronze dir or S3/MinIO."""
    key = bronze_trade_key(cfg["storage"].get("bronze_prefix", "bronze"), native_symbol, date_str)
    if local_dir is not None:
        return _local_zip_path(local_dir, native_symbol, date_str, key).read_bytes()

    if s3_client is None:
        s3_client = make_s3_client(cfg)
    resp = s3_client.get_object(Bucket=cfg["storage"]["bucket"], Key=key)
    return resp["Body"].read()


def resolve_zip_path(
    cfg: dict,
    native_symbol: str,
    date_str: str,
    *,
    tmp_dir: Path,
    local_dir: str | Path | None = None,
    s3_client=None,
) -> Path:
    """Return an on-disk path to the daily trades zip, streaming S3 downloads to `tmp_dir`."""
    key = bronze_trade_key(cfg["storage"].get("bronze_prefix", "bronze"), native_symbol, date_str)
    if local_dir is not None:
        return _local_zip_path(local_dir, native_symbol, date_str, key)

    if s3_client is None:
        s3_client = make_s3_client(cfg)
    dest = tmp_dir / f"{native_symbol.upper()}-{date_str}.zip"
    bucket = cfg["storage"]["bucket"]
    if hasattr(s3_client, "download_file"):
        s3_client.download_file(bucket, key, str(dest))
        return dest

    body = s3_client.get_object(Bucket=bucket, Key=key)["Body"]
    with dest.open("wb") as fh:
        if hasattr(body, "iter_chunks"):
            for chunk in body.iter_chunks(chunk_size=1024 * 1024):
                fh.write(chunk)
        else:
            fh.write(body.read())
    return dest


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
    on_delivery: Callable[[Any, Any], None] | None = None,
) -> None:
    """Publish a JSON record, draining producer queue via poll() when BufferError occurs."""
    payload = json.dumps(record, separators=(",", ":"))
    while True:
        try:
            if on_delivery is not None:
                producer.produce(topic_name, key=key, value=payload, on_delivery=on_delivery)
            else:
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
    from_ts_us: int | None = None,
    to_ts_us: int | None = None,
    stats: dict[str, int] | None = None,
    flush_fn: Callable[[], int] | None = None,
    delivery_errors: int = 0,
    delivery_errors_fn: Callable[[], int] | None = None,
    synthetic_labels: Sequence[dict] | None = None,
    ground_truth_path: str | Path | None = None,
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

    unflushed = flush_fn() if flush_fn is not None else 0
    total_delivery_errors = (
        delivery_errors_fn() if delivery_errors_fn is not None else delivery_errors
    ) + max(0, int(unflushed))

    labels_list = list(synthetic_labels or ())
    if ground_truth_path is not None:
        write_ground_truth(labels_list, ground_truth_path)

    manifest = {
        "run_id": run_id,
        "topic": target_topic,
        "symbols": list(symbols),
        "dates": list(dates),
        "from_ts_us": from_ts_us,
        "to_ts_us": to_ts_us,
        "speed": speed,
        "count": count,
        "skipped_bad_rows": (stats or {}).get("skipped_bad_rows", 0),
        "delivery_errors": total_delivery_errors,
        "synthetic_events": len(labels_list),
        "first_event_ts_us": first_event_ts_us,
        "last_event_ts_us": last_event_ts_us,
    }
    if ground_truth_path is not None:
        manifest["ground_truth_path"] = str(ground_truth_path)
    if manifest_path is not None:
        out = Path(manifest_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    log.info(
        f"replay complete run_id={run_id} count={count} "
        f"skipped={manifest['skipped_bad_rows']} delivery_errors={total_delivery_errors} "
        f"first={first_event_ts_us} last={last_event_ts_us}"
    )
    return manifest


def _kafka_publish(cfg: dict):
    from confluent_kafka import Producer

    log = get_logger("replay.binance_vision")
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
            log.error(f"replay kafka delivery failed topic={t_name}: {err}")

    def publish(topic_name: str, key: str, record: dict) -> None:
        produce_with_backpressure(producer, topic_name, key, record, on_delivery=_on_delivery)

    return producer, publish, delivery_errors


def _parse_intensities(raw: str) -> list[float]:
    values = [float(item.strip()) for item in raw.split(",") if item.strip()]
    if not values or any(v <= 0 for v in values):
        raise ValueError(f"--inject-intensities must contain positive floats, got {raw!r}")
    return values


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", action="append", required=True)
    parser.add_argument("--date", action="append", default=[])
    parser.add_argument("--speed", type=float, default=None, help="default: config replay.speed")
    parser.add_argument(
        "--run-id",
        default="auto",
        help="Replay run id ('auto' generates a unique timestamped run id)",
    )
    parser.add_argument(
        "--local-dir", type=str, default=None, help="Read Bronze zips from local dir"
    )
    parser.add_argument("--from", dest="from_ts", type=str, default=None)
    parser.add_argument("--to", dest="to_ts", type=str, default=None)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--stdout", action="store_true")
    parser.add_argument("--manifest-out", type=str, default=None)
    parser.add_argument(
        "--inject-spec", type=str, default=None, help="JSON file of SyntheticEventSpec objects"
    )
    parser.add_argument("--inject-pumps", type=int, default=0)
    parser.add_argument("--inject-wash", type=int, default=0)
    parser.add_argument(
        "--inject-intensities",
        type=str,
        default="0.8,1.2,1.6,2.0,3.0,5.0",
        help="Comma-separated positive intensity multipliers",
    )
    parser.add_argument("--inject-duration-seconds", type=int, default=60)
    parser.add_argument("--inject-gap-seconds", type=int, default=300)
    parser.add_argument("--inject-base-price", type=float, default=None)
    parser.add_argument("--inject-base-qty", type=float, default=1.0)
    parser.add_argument("--inject-seed", type=int, default=42)
    parser.add_argument(
        "--inject-only",
        action="store_true",
        help="Emit synthetic (and optional background) trades without loading Bronze zips",
    )
    parser.add_argument(
        "--inject-background-minutes",
        type=int,
        default=None,
        help="Baseline background minutes before synthetic events (default: 10 in --inject-only, 0 otherwise)",
    )
    parser.add_argument(
        "--ground-truth-out",
        type=str,
        default=None,
        help="Write synthetic event ground-truth labels (.json or .jsonl)",
    )
    args = parser.parse_args(argv)

    if not args.date and not args.inject_only:
        parser.error("Provide at least one --date or pass --inject-only")

    cfg = load_config()
    run_id = generate_run_id() if (not args.run_id or args.run_id == "auto") else args.run_id
    speed = float(cfg["replay"]["speed"]) if args.speed is None else args.speed
    from_ts_us = parse_time_bound_us(args.from_ts)
    to_ts_us = parse_time_bound_us(args.to_ts)
    stats: dict[str, int] = {"skipped_bad_rows": 0}
    upper_symbols = [s.upper() for s in args.symbol]
    bg_minutes = (
        args.inject_background_minutes
        if args.inject_background_minutes is not None
        else (10 if args.inject_only else 0)
    )
    has_injection = bool(
        args.inject_spec or args.inject_pumps > 0 or args.inject_wash > 0 or args.inject_only
    )

    producer = None
    publish = None
    delivery_errors = [0]
    if not args.stdout:
        producer, publish, delivery_errors = _kafka_publish(cfg)

    with tempfile.TemporaryDirectory(prefix="cg-replay-") as tmp_dir:
        tmp_path = Path(tmp_dir)
        s3_client = (
            None if (args.local_dir is not None or args.inject_only) else make_s3_client(cfg)
        )
        streams: list[Iterator[dict]] = []
        if not args.inject_only:
            for sym in upper_symbols:
                for d in args.date:
                    zpath = resolve_zip_path(
                        cfg,
                        sym,
                        d,
                        tmp_dir=tmp_path,
                        local_dir=args.local_dir,
                        s3_client=s3_client,
                    )
                    streams.append(
                        to_canonical(
                            iter_zip_rows(zpath),
                            sym,
                            run_id,
                            from_ts_us=from_ts_us,
                            to_ts_us=to_ts_us,
                            stats=stats,
                        )
                    )

        synthetic_labels: list[dict] = []
        if has_injection:
            anchor_ts_us = from_ts_us
            anchor_price = args.inject_base_price
            if streams and (anchor_ts_us is None or anchor_price is None):
                first_trade = next(streams[0], None)
                if first_trade is not None:
                    streams[0] = itertools.chain([first_trade], streams[0])
                    if anchor_ts_us is None:
                        anchor_ts_us = first_trade["event_ts_us"] + 60 * US_PER_SECOND
                    if anchor_price is None:
                        anchor_price = float(first_trade["price"])

            if anchor_ts_us is None:
                # Default deterministic anchor for standalone --inject-only runs
                anchor_ts_us = 1_767_225_600_000_000  # 2026-01-01T00:00:00Z
            if anchor_price is None:
                anchor_price = 100.0

            bg_duration_s = max(0, bg_minutes * 60)
            events_start_us = anchor_ts_us + bg_duration_s * US_PER_SECOND
            if bg_duration_s > 0:
                for sym_idx, sym in enumerate(upper_symbols):
                    bg_trades = generate_background_trades(
                        sym,
                        start_ts_us=anchor_ts_us,
                        duration_seconds=bg_duration_s,
                        base_price=anchor_price,
                        base_trade_qty=args.inject_base_qty,
                        run_id=run_id,
                        seed=args.inject_seed + sym_idx,
                    )
                    streams.append(iter(bg_trades))

            specs: list[SyntheticEventSpec] = []
            if args.inject_spec:
                specs.extend(load_specs_from_json(args.inject_spec))
            intensities = _parse_intensities(args.inject_intensities)
            primary_sym = upper_symbols[0]
            if args.inject_pumps > 0:
                specs.extend(
                    build_recall_sweep_specs(
                        primary_sym,
                        start_ts_us=events_start_us,
                        count=args.inject_pumps,
                        typology="pump_and_dump",
                        intensities=intensities,
                        base_price=anchor_price,
                        base_trade_qty=args.inject_base_qty,
                        duration_seconds=args.inject_duration_seconds,
                        gap_seconds=args.inject_gap_seconds,
                        seed=args.inject_seed,
                    )
                )
            if args.inject_wash > 0:
                wash_start_us = events_start_us
                if specs:
                    last_spec = max(
                        specs,
                        key=lambda s: (
                            s.start_ts_us
                            + (s.duration_seconds + s.dump_duration_seconds) * US_PER_SECOND
                        ),
                    )
                    wash_start_us = (
                        last_spec.start_ts_us
                        + (
                            last_spec.duration_seconds
                            + last_spec.dump_duration_seconds
                            + args.inject_gap_seconds
                        )
                        * US_PER_SECOND
                    )
                specs.extend(
                    build_recall_sweep_specs(
                        primary_sym,
                        start_ts_us=wash_start_us,
                        count=args.inject_wash,
                        typology="wash_trading",
                        intensities=intensities,
                        base_price=anchor_price,
                        base_trade_qty=args.inject_base_qty,
                        duration_seconds=args.inject_duration_seconds,
                        gap_seconds=args.inject_gap_seconds,
                        dump_duration_seconds=0,
                        seed=args.inject_seed + 10_000,
                    )
                )
            if specs:
                syn_trades, synthetic_labels = generate_synthetic_stream(specs, run_id=run_id)
                streams.append(iter(syn_trades))

        try:
            manifest = replay_trades(
                streams,
                run_id=run_id,
                symbols=upper_symbols,
                dates=args.date,
                speed=speed,
                publish=publish,
                stdout_mode=args.stdout,
                limit=args.limit,
                manifest_path=args.manifest_out,
                from_ts_us=from_ts_us,
                to_ts_us=to_ts_us,
                stats=stats,
                flush_fn=(lambda: producer.flush(10.0)) if producer is not None else None,
                delivery_errors_fn=lambda: delivery_errors[0],
                synthetic_labels=synthetic_labels,
                ground_truth_path=args.ground_truth_out,
            )
            print(json.dumps(manifest, indent=2))
        finally:
            if producer is not None:
                producer.flush(10.0)


if __name__ == "__main__":
    main()
