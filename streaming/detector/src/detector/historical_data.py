"""Public historical data and causal demo baselines for DET-01."""

import csv
import hashlib
import io
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from statistics import fmean, pstdev
from urllib.request import urlopen
from uuid import uuid4
from zipfile import ZipFile

from cryptoguard_common.binance_vision import COLUMNS
from cryptoguard_common.features import window_features
from cryptoguard_common.timeutil import US_PER_SECOND, UTC, epoch_to_us, floor_to_window, iso_to_us

CATALOG = Path(__file__).resolve().parents[2] / "demo" / "events.csv"
LABELS_URL = (
    "https://raw.githubusercontent.com/SystemsLab-Sapienza/pump-and-dump-dataset/"
    "master/pump_telegram.csv"
)
MINUTE_US = 60 * US_PER_SECOND
ARCHIVE_LIMIT = 8 * 1024 * 1024


@dataclass(frozen=True)
class ReplayEvent:
    base: str
    baseline_day: date
    control_day: date
    event_day: date
    hour_utc: str
    role: str
    other_label_utc: str = ""

    @property
    def symbol(self) -> str:
        return f"{self.base}-BTC"

    @property
    def days(self) -> tuple[date, date, date]:
        return self.baseline_day, self.control_day, self.event_day

    def center(self, day: date) -> int:
        return iso_to_us(f"{day}T{self.hour_utc}:00Z")


def event_catalog(path: Path | None = None) -> dict[str, ReplayEvent]:
    events = {}
    with (path or CATALOG).open(encoding="utf-8", newline="") as file:
        for row in csv.DictReader(file):
            event = ReplayEvent(
                row["base"],
                date.fromisoformat(row["baseline_day"]),
                date.fromisoformat(row["control_day"]),
                date.fromisoformat(row["event_day"]),
                row["hour_utc"],
                row["role"],
                row["other_label_utc"],
            )
            if not re.fullmatch("[A-Z0-9]{2,15}", event.base) or event.base in events:
                raise ValueError(f"Invalid or duplicate event: {event.base}")
            if not event.baseline_day < event.control_day < event.event_day:
                raise ValueError(f"{event.symbol}: expected baseline < control < event")
            event.center(event.event_day)  # validate UTC timestamp before any requests
            events[event.base] = event
    return events


def check_budget(events: list[ReplayEvent], budget: dict) -> None:
    if not events or len({e.symbol for e in events}) != len(events):
        raise ValueError("Choose distinct replay events")
    dates = {day for event in events for day in event.days}
    symbols = {event.symbol for event in events} | {"BTC-USDT"}
    if len(dates) > budget["max_days_history"] or len(symbols) > budget["max_symbols"]:
        raise ValueError(
            f"Replay exceeds the local data budget ({len(dates)} dates, {len(symbols)} symbols)"
        )


def atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        temp.write_bytes(data)
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def _download(url: str, limit: int) -> bytes:
    with urlopen(url, timeout=25) as response:
        payload = response.read(limit + 1)
    if len(payload) > limit:
        raise ValueError(f"Download exceeds the demo limit for {url}")
    return payload


def _archive(
    cache: Path, directory: str, file: str, *, cache_only: bool
) -> tuple[list[list[str]], dict]:
    url = f"https://data.binance.vision/data/spot/daily/{directory}/{file}"
    path, checksum_path = cache / file, cache / f"{file}.sha256"
    if cache_only and not (path.is_file() and checksum_path.is_file()):
        raise FileNotFoundError(f"Missing cached ZIP or checksum for {file}")
    expected = (
        checksum_path.read_text().strip()
        if checksum_path.is_file()
        else _download(f"{url}.CHECKSUM", 1024).decode("ascii").split()[0]
    )
    payload = path.read_bytes() if path.is_file() else _download(url, ARCHIVE_LIMIT)
    if len(payload) > ARCHIVE_LIMIT or hashlib.sha256(payload).hexdigest() != expected:
        raise ValueError(f"Invalid cached or downloaded archive {path}")
    if not path.is_file():
        atomic_write(path, payload)
    if not checksum_path.is_file():
        atomic_write(checksum_path, expected.encode("ascii"))
    with ZipFile(io.BytesIO(payload)) as archive:
        (member,) = [entry for entry in archive.infolist() if entry.filename.endswith(".csv")]
        if member.file_size > 12 * ARCHIVE_LIMIT:
            raise ValueError(f"Uncompressed archive exceeds the demo limit for {url}")
        with archive.open(member) as csv_file:
            rows = [
                row for row in csv.reader(io.TextIOWrapper(csv_file)) if row and row[0].isdigit()
            ]
    return rows, {"url": url, "sha256": expected, "bytes": len(payload)}


def convert_trade(row: list[str], rates: dict[int, float], event: ReplayEvent) -> dict:
    native_symbol = f"{event.base}BTC"
    fields = dict(zip(COLUMNS, row, strict=False))
    trade_id, timestamp = fields["trade_id"], epoch_to_us(fields["time"])
    price, qty, quote = (float(fields[key]) for key in ("price", "qty", "quote_qty"))
    maker = fields["is_buyer_maker"].lower()
    if maker not in {"true", "false", "0", "1"}:
        raise ValueError(f"Unknown Binance buyer-maker flag {maker!r}")
    # The BTCUSDT candle for the previous minute has already closed.
    rate = rates.get(floor_to_window(timestamp, 60) - MINUTE_US)
    return {
        "schema_version": "1.0",
        "event_id": f"binance:{native_symbol}:{trade_id}",
        "exchange": "binance",
        "symbol": event.symbol,
        "base": event.base,
        "quote": "BTC",
        "native_symbol": native_symbol,
        "trade_id": trade_id,
        "price": price,
        "qty": qty,
        "quote_qty": quote,
        "quote_qty_usd": quote * rate if rate is not None else None,
        "taker_side": "sell" if maker in {"true", "1"} else "buy",
        "event_ts_us": timestamp,
    }


def baseline_snapshots(
    trades: list[dict], event: ReplayEvent, *, include_empty: bool = False
) -> dict[str, dict]:
    """Use one verified baseline day. An unknown USD minute is never a zero."""
    windows = defaultdict(list)
    for trade in trades:
        windows[floor_to_window(trade["event_ts_us"], 60)].append(trade)
    by_hour = defaultdict(list)
    occupied = defaultdict(int)
    for start, rows in windows.items():
        timestamp = datetime.fromtimestamp(start // US_PER_SECOND, tz=UTC)
        if timestamp.date() != event.baseline_day:
            raise ValueError("Unexpected trade outside the baseline day")
        hour = timestamp.hour
        occupied[hour] += 1
        feature = window_features(
            rows,
            symbol=event.symbol,
            exchange="binance",
            window_seconds=60,
            window_start_ts_us=start,
            computed_at_ts_us=start + MINUTE_US,
        )
        if feature["volume_usd"] is not None:
            by_hour[hour].append(feature["volume_usd"])
    snapshots = {}
    for hour, values in by_hour.items():
        if include_empty:
            values.extend([0.0] * (60 - occupied[hour]))
        if len(values) >= 2 and fmean(values) > 0:
            snapshot = {
                "mean_volume_usd": fmean(values),
                "std_volume_usd": pstdev(values),
                "n_windows": len(values),
                "as_of_date": event.baseline_day.isoformat(),
            }
            for exchange in ("binance", "ALL"):
                snapshots[f"baseline:{event.symbol}:{exchange}:{hour}"] = snapshot
    return snapshots


def label_times(label_data: bytes, event: ReplayEvent) -> list[str]:
    """Collapse identical announcements and keep the catalog's earliest labeled minute."""
    rows = csv.DictReader(io.StringIO(label_data.decode("utf-8-sig")))
    times = set()
    for row in rows:
        if row["symbol"] != event.base or row["exchange"].lower() != "binance":
            continue
        if row["date"] in {str(event.baseline_day), str(event.control_day)}:
            raise ValueError(f"{event.symbol}: baseline or control day contains a label")
        if row["date"] == str(event.event_day):
            times.add(row["hour"])
    if not times or min(times) != event.hour_utc:
        raise ValueError(f"{event.symbol}: expected first label at {event.hour_utc} UTC")
    expected = {event.hour_utc, event.other_label_utc} - {""}
    if times != expected:
        raise ValueError(f"{event.symbol}: review changed labels {sorted(times)} before replay")
    return sorted(times)


def load_historical_data(
    cache: Path, budget: dict, event: ReplayEvent, *, cache_only: bool = False
) -> dict:
    check_budget([event], budget)
    label_path = cache / "pump_telegram.csv"
    if not label_path.is_file() and not cache_only:
        atomic_write(label_path, _download(LABELS_URL, 256 * 1024))
    label_data = label_path.read_bytes()
    times = label_times(label_data, event)
    sources = [{"url": LABELS_URL, "sha256": hashlib.sha256(label_data).hexdigest()}]
    native = f"{event.base}BTC"
    rates = {}
    by_day = {}
    for day in event.days:
        candles, fx_source = _archive(
            cache, "klines/BTCUSDT/1m", f"BTCUSDT-1m-{day}.zip", cache_only=cache_only
        )
        rates.update({epoch_to_us(row[0]): float(row[4]) for row in candles})
        rows, trade_source = _archive(
            cache, f"trades/{native}", f"{native}-trades-{day}.zip", cache_only=cache_only
        )
        if not rows or not candles:
            raise ValueError(f"{event.symbol}: empty trades or BTCUSDT archive on {day}")
        by_day[day] = sorted(
            (convert_trade(row, rates, event) for row in rows),
            key=lambda trade: (trade["event_ts_us"], int(trade["trade_id"])),
        )
        if any(
            datetime.fromtimestamp(row["event_ts_us"] // US_PER_SECOND, tz=UTC).date() != day
            for row in (by_day[day][0], by_day[day][-1])
        ):
            raise ValueError(f"{event.symbol}: trade outside archive date {day}")
        sources.extend((fx_source, trade_source))
    return {
        "trades": [*by_day[event.control_day], *by_day[event.event_day]],
        "trade_counts": {day.isoformat(): len(rows) for day, rows in by_day.items()},
        "snapshots": baseline_snapshots(by_day[event.baseline_day], event),
        "baseline_trades": by_day[event.baseline_day],
        "label_ts_us": event.center(event.event_day),
        "label_times": times,
        "sources": sources,
    }
