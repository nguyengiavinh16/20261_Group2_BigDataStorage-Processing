"""Validate an MLS-08 ground-truth/URL package offline; never download market data."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path
from urllib.parse import urlsplit

from cg_ml.evaluation.events import REQUIRED_COLUMNS
from cryptoguard_common.config import load_config
from cryptoguard_common.timeutil import epoch_to_us, us_to_iso

GROUND_TRUTH = "ground_truth.csv"
URL_MANIFEST = "binance_vision_urls.csv"
URL_COLUMNS = ("dataset", "native_symbol", "day", "url")


def read_csv(path: Path, required: tuple[str, ...]) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        missing = set(required) - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{path}: missing columns {sorted(missing)}")
        rows = []
        for line, row in enumerate(reader, 2):
            if None in row or any(row[c] is None for c in required):
                raise ValueError(f"{path}:{line}: malformed CSV row")
            if not any((v or "").strip() for v in row.values()):
                continue
            rows.append({k: (v or "").strip() for k, v in row.items()})
    if not rows:
        raise ValueError(f"{path}: no data rows")
    return rows


def inspect_rows(events: list[dict], links: list[dict], budget: dict) -> dict:
    """Check shape, uniqueness and listed trade/price coverage, without claiming files exist."""
    ids = set()
    event_days = []
    quotes = {}
    for row in events:
        eid, symbol = row["event_id"], row["symbol"]
        if not eid or eid in ids:
            raise ValueError(f"ground truth: empty or duplicate event_id {eid!r}")
        ids.add(eid)
        if not re.fullmatch(r"[A-Z0-9]{2,15}-[A-Z0-9]{2,10}", symbol):
            raise ValueError(f"{eid}: expected canonical BASE-QUOTE symbol")
        if row["exchange"] != "binance" or row["quote"] != symbol.split("-")[-1]:
            raise ValueError(f"{eid}: exchange must be binance and quote must match symbol")
        if row["has_trade_data"].lower() not in {"true", "false", "1", "0", "yes", "no"}:
            raise ValueError(f"{eid}: invalid has_trade_data")
        ts = int(row["start_ts_us"])
        if ts <= 0 or epoch_to_us(ts) != ts:
            raise ValueError(f"{eid}: start_ts_us must be integer epoch microseconds UTC")
        event_days.append(us_to_iso(ts)[:10])
        quotes[symbol.replace("-", "")] = row["quote"]

    keys, urls = set(), set()
    trade_days = defaultdict(set)
    for row in links:
        kind, native, day, url = (row[c] for c in URL_COLUMNS)
        if kind not in {"trades", "klines_1m"}:
            raise ValueError(f"manifest: unsupported dataset {kind!r}")
        if not re.fullmatch(r"[A-Z0-9]+", native) or date.fromisoformat(day).isoformat() != day:
            raise ValueError(f"manifest: invalid native_symbol/day {native!r}/{day!r}")
        suffix = (
            f"/trades/{native}/{native}-trades-{day}.zip"
            if kind == "trades"
            else f"/klines/{native}/1m/{native}-1m-{day}.zip"
        )
        parsed = urlsplit(url)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.query
            or parsed.fragment
            or not parsed.path.endswith(suffix)
        ):
            raise ValueError(f"manifest: URL does not match dataset/symbol/day: {url!r}")
        key = kind, native, day
        if key in keys or url in urls:
            raise ValueError(f"manifest: duplicate file {key}")
        keys.add(key)
        urls.add(url)
        if kind == "trades":
            trade_days[native].add(day)

    for row, day in zip(events, event_days, strict=True):
        if row["has_trade_data"].lower() in {"true", "1", "yes"}:
            key = "trades", row["symbol"].replace("-", ""), day
            if key not in keys:
                raise ValueError(f"{row['event_id']}: manifest missing event-day trades")
    for native, days in trade_days.items():
        if quotes.get(native) == "BTC":
            for day in sorted(days):
                if ("klines_1m", "BTCUSDT", day) not in keys:
                    raise ValueError(f"manifest: missing BTCUSDT price URL for {native}/{day}")

    violations = []
    if len(trade_days) > budget["max_symbols"]:
        violations.append(f"{len(trade_days)} trade symbols > max_symbols={budget['max_symbols']}")
    for native, days in sorted(trade_days.items()):
        if len(days) > budget["max_days_history"]:
            violations.append(
                f"{native}: {len(days)} days > max_days_history={budget['max_days_history']}"
            )
    return {
        "events": len(events),
        "symbols": len(quotes),
        "first_event_day": min(event_days),
        "last_event_day": max(event_days),
        "quotes": dict(sorted(Counter(r["quote"] for r in events).items())),
        "files": dict(sorted(Counter(r["dataset"] for r in links).items())),
        "downloaded_data_verified": False,
        "download_budget": {
            "limits": budget,
            "within_budget": not violations,
            "violations": violations,
        },
    }


def load_package(directory: Path, cfg: dict) -> tuple[Path, dict]:
    events_path, urls_path = directory / GROUND_TRUTH, directory / URL_MANIFEST
    events = read_csv(events_path, REQUIRED_COLUMNS)
    links = read_csv(urls_path, URL_COLUMNS)
    summary = inspect_rows(events, links, cfg["data_budget"])
    summary["sources"] = {
        name: {
            "path": str(path.resolve()),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }
        for name, path in ((GROUND_TRUTH, events_path), (URL_MANIFEST, urls_path))
    }
    return events_path, summary


def add_event_arguments(parser: argparse.ArgumentParser) -> None:
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--events", type=Path, help="ground_truth.csv or exported pump_cases.csv")
    source.add_argument(
        "--dataset-dir",
        type=Path,
        help="directory containing ground_truth.csv and binance_vision_urls.csv",
    )


def resolve_events(args: argparse.Namespace, cfg: dict) -> tuple[Path, dict | None]:
    if args.dataset_dir is not None:
        return load_package(args.dataset_dir, cfg)
    return args.events, None


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-dir", required=True, type=Path)
    args = parser.parse_args(argv)
    _, summary = load_package(args.dataset_dir, load_config())
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
