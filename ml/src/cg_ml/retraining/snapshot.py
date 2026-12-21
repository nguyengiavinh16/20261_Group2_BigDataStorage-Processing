"""Freeze bounded Gold exports and explicitly reviewed label coverage (MLS-08).

The manifest is an internal R5 artifact, not a new Kafka/table contract. It never downloads trades.
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import hashlib
import io
import json
import math
import re
import tempfile
from pathlib import Path

import pandas as pd

from cg_ml.evaluation.events import REQUIRED_COLUMNS, read_event_rows
from cg_ml.retraining.identity import digest, encoded
from cg_ml.retraining.settings import configuration
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import epoch_to_us, now_us, us_to_iso

FILES = ("features.jsonl", "events.csv", "coverage.json")


def timestamp(value) -> int:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or value <= 0
        or epoch_to_us(value) != value
    ):
        raise ValueError("expected integer epoch microseconds UTC")
    return value


def reviewed_coverage(document: dict) -> list[dict]:
    as_of = timestamp(document["labels_as_of_ts_us"])
    if not document.get("source") or not document.get("intervals"):
        raise ValueError("coverage must name its label source and reviewed intervals")
    intervals = document["intervals"]
    for row in intervals:
        lo, hi = timestamp(row["from_ts_us"]), timestamp(row["to_ts_us"])
        if (
            lo >= hi
            or hi > as_of
            or not re.fullmatch(r"[A-Z0-9]{2,15}-[A-Z0-9]{2,10}", row["symbol"])
        ):
            raise ValueError("invalid reviewed coverage interval / label watermark")
        if row["exchange"] != "binance":
            raise ValueError("MLS-08 retraining currently consumes Binance ground truth")
    keys = {(r["symbol"], r["exchange"], r["from_ts_us"], r["to_ts_us"]) for r in intervals}
    return [dict(symbol=s, exchange=e, from_ts_us=lo, to_ts_us=hi) for s, e, lo, hi in sorted(keys)]


def covered(row: dict, intervals: list[dict], lo: int, hi: int) -> bool:
    return any(
        r["symbol"] == row["symbol"]
        and r["exchange"] == row["exchange"]
        and r["from_ts_us"] <= lo
        and hi <= r["to_ts_us"]
        for r in intervals
    )


def _plain(value):
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return None
    return value.item() if hasattr(value, "item") else value


def feature_records(frame: pd.DataFrame) -> list[dict]:
    records = []
    keys = set()
    for raw in frame.drop(columns=["window_start", "dt"], errors="ignore").to_dict("records"):
        row = {k: _plain(v) for k, v in raw.items()}
        row.setdefault("schema_version", "1.0")
        row.setdefault("volume_z", None)
        row.setdefault("baseline_volume_usd", None)
        validate(row, "symbol_features_1m.v1")
        start, end = timestamp(row["window_start_ts_us"]), timestamp(row["window_end_ts_us"])
        if row["window_seconds"] != 60 or end - start != 60_000_000:
            continue
        key = row["symbol"], row["exchange"], start
        if key in keys:
            raise ValueError(f"duplicate Gold feature window: {key}")
        keys.add(key)
        records.append(row)
    return sorted(records, key=lambda r: (r["window_start_ts_us"], r["symbol"], r["exchange"]))


def event_records(path: Path) -> list[dict]:
    rows = read_event_rows(path, allow_gold=True)
    seen = set()
    for row in rows:
        if any(not row.get(k) for k in REQUIRED_COLUMNS):
            raise ValueError("ground truth missing required values")
        if (
            not re.fullmatch(r"[A-Z0-9]{2,15}-[A-Z0-9]{2,10}", row["symbol"])
            or row["quote"] != row["symbol"].split("-")[-1]
            or row["exchange"] != "binance"
        ):
            raise ValueError("ground truth symbol, quote and exchange are inconsistent")
        timestamp(int(row["start_ts_us"]))
        if row["event_id"] in seen or row["has_trade_data"].lower() not in {
            "true",
            "false",
            "1",
            "0",
            "yes",
            "no",
        }:
            raise ValueError("duplicate event or invalid has_trade_data")
        seen.add(row["event_id"])
    return sorted(rows, key=lambda r: (int(r["start_ts_us"]), r["event_id"]))


def build_snapshot(
    records: list[dict], events: list[dict], coverage: dict, revision: str, cfg: dict
) -> tuple[dict, dict[str, bytes]]:
    from cg_ml.training.dataset import MATCH_AFTER_US, MATCH_BEFORE_US

    if not revision.strip():
        raise ValueError("source revision is required")
    intervals = reviewed_coverage(coverage)
    chosen = [
        r for r in records if covered(r, intervals, r["window_start_ts_us"], r["window_end_ts_us"])
    ]
    if not chosen or len(chosen) > cfg["retraining"]["max_rows"]:
        raise ValueError("reviewed feature cohort is empty or exceeds max_rows")
    days = {}
    for row in chosen:
        days.setdefault(row["symbol"], set()).add(us_to_iso(row["window_start_ts_us"])[:10])
    budget = cfg["data_budget"]
    if len(days) > budget["max_symbols"] or any(
        len(d) > budget["max_days_history"] for d in days.values()
    ):
        raise ValueError("snapshot exceeds local data_budget; prepare a smaller cohort")
    selected_events = []
    for event in events:
        start = int(event["start_ts_us"])
        lo, hi = start - MATCH_BEFORE_US, start + MATCH_AFTER_US + 60_000_000
        intersects = any(
            r["symbol"] == event["symbol"]
            and r["exchange"] == event["exchange"]
            and lo < r["to_ts_us"]
            and r["from_ts_us"] < hi
            for r in intervals
        )
        if intersects:
            if not covered(event, intervals, lo, hi):
                raise ValueError(
                    f"reviewed coverage cuts the matching window of {event['event_id']}"
                )
            selected_events.append({k: event[k] for k in REQUIRED_COLUMNS})
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, fieldnames=REQUIRED_COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(selected_events)
    payloads = {
        "features.jsonl": b"".join(encoded(r) for r in chosen),
        "events.csv": stream.getvalue().encode(),
        "coverage.json": encoded(coverage),
    }
    if any(len(body) > cfg["retraining"]["max_file_bytes"] for body in payloads.values()):
        raise ValueError("snapshot file exceeds max_file_bytes")
    files = {name: {"sha256": digest(body), "bytes": len(body)} for name, body in payloads.items()}
    cohort_hash = hashlib.sha256()
    for row in chosen:
        cohort_hash.update(
            encoded(
                {k: v for k, v in row.items() if k not in {"computed_at_ts_us", "replay_run_id"}}
            )
        )
    cohort_hash.update(encoded({"events": selected_events, "intervals": intervals}))
    cohort_id = cohort_hash.hexdigest()
    manifest = {
        "schema_version": "1.0",
        "source_revision": revision,
        "cohort_id": cohort_id,
        "files": files,
        "rows": len(chosen),
        "events": len(selected_events),
        "excluded_unreviewed_rows": len(records) - len(chosen),
    }
    manifest["snapshot_id"] = digest(encoded(manifest))
    return manifest, payloads


def verify_snapshot(
    manifest: dict, payloads: dict[str, bytes], cfg: dict
) -> tuple[pd.DataFrame, list[dict], dict]:
    identity = {k: v for k, v in manifest.items() if k != "snapshot_id"}
    if manifest.get("schema_version") != "1.0" or digest(encoded(identity)) != manifest.get(
        "snapshot_id"
    ):
        raise ValueError("invalid snapshot manifest identity")
    if set(manifest["files"]) != set(FILES) or set(payloads) != set(FILES):
        raise ValueError("unexpected snapshot files")
    for name, body in payloads.items():
        expected = manifest["files"][name]
        if (
            len(body) > cfg["retraining"]["max_file_bytes"]
            or len(body) != expected["bytes"]
            or digest(body) != expected["sha256"]
        ):
            raise ValueError(f"snapshot content mismatch: {name}")
    rows = [json.loads(line) for line in payloads["features.jsonl"].splitlines()]
    frame = pd.DataFrame(rows)
    records = feature_records(frame)
    events = list(csv.DictReader(io.StringIO(payloads["events.csv"].decode())))
    coverage = json.loads(payloads["coverage.json"])
    rebuilt, _ = build_snapshot(records, events, coverage, manifest["source_revision"], cfg)
    if (
        rebuilt["cohort_id"] != manifest["cohort_id"]
        or len(records) != manifest["rows"]
        or len(events) != manifest["events"]
    ):
        raise ValueError("snapshot cohort does not match its manifest")
    return frame, events, coverage


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--features", required=True)
    parser.add_argument("--events", required=True)
    parser.add_argument("--coverage", required=True)
    parser.add_argument("--source-revision", required=True)
    parser.add_argument("--out-dir", type=Path, default=Path("data/retraining/snapshots"))
    parser.add_argument(
        "--publish",
        action="store_true",
        help="publish to configured MinIO and update latest pointer",
    )
    args = parser.parse_args(argv)
    cfg = configuration()
    from cg_ml.retraining.storage import SnapshotStorage

    storage = SnapshotStorage(cfg)
    feature_body = io.BytesIO(storage.read_source(args.features))
    frame = (
        pd.read_csv(feature_body, dtype={"schema_version": str})
        if args.features.endswith(".csv")
        else pd.read_parquet(feature_body)
    )
    with tempfile.TemporaryDirectory() as staging:
        event_file = Path(staging) / "events.csv"
        event_file.write_bytes(storage.read_source(args.events))
        manifest, payloads = build_snapshot(
            feature_records(frame),
            event_records(event_file),
            json.loads(storage.read_source(args.coverage)),
            args.source_revision,
            cfg,
        )
    args.out_dir.mkdir(parents=True, exist_ok=True)
    target = args.out_dir / manifest["snapshot_id"]
    if not target.exists():
        with tempfile.TemporaryDirectory(dir=args.out_dir) as tmp:
            folder = Path(tmp) / "snapshot"
            folder.mkdir()
            for name, body in payloads.items():
                (folder / name).write_bytes(body)
            (folder / "manifest.json").write_bytes(encoded(manifest))
            with contextlib.suppress(FileExistsError):
                folder.rename(target)
    uri = str((target / "manifest.json").resolve())
    if args.publish:
        uri = storage.publish(manifest, payloads)
    print(
        json.dumps(
            {
                "snapshot_id": manifest["snapshot_id"],
                "cohort_id": manifest["cohort_id"],
                "uri": uri,
                "created_at_ts_us": now_us(),
            }
        )
    )


if __name__ == "__main__":
    main()
