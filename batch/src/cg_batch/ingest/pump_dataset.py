"""Sapienza pump-and-dump dataset downloader & parser producing microsecond timestamps (BAT-06)."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
from typing import Any

from cg_batch.bronze_store import BronzeStore, bronze_key_pump_dataset
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger
from cryptoguard_common.reference import symbol_map
from cryptoguard_common.timeutil import epoch_to_us, iso_to_us

log = get_logger("cg_batch.ingest.pump_dataset")

SAPIENZA_PUMP_CSV_URLS = (
    "https://raw.githubusercontent.com/SystemsLab-Sapienza/pump-and-dump-dataset/master/pump_telegram.csv",
    "https://raw.githubusercontent.com/SystemsLab-Sapienza/pump-and-dump-dataset/main/pump_telegram.csv",
)


class PumpDatasetIngestError(RuntimeError):
    """Raised on pump dataset download error."""


def _normalize_pump_symbol(raw_symbol: str, exchange: str, raw_quote: str | None = None) -> str:
    sym = raw_symbol.strip().upper().lstrip("$")
    if not sym:
        raise ValueError("Missing symbol")
    smap = symbol_map()

    if any(sep in sym for sep in ("-", "/", "_")):
        if (exchange, sym) in smap:
            return smap[(exchange, sym)].symbol
        for sep in ("-", "/", "_"):
            if sep in sym:
                b, q = sym.split(sep, 1)
                return f"{b}-{q}"

    if raw_quote and raw_quote.strip():
        return f"{sym}-{raw_quote.strip().upper()}"

    if (exchange, sym) in smap:
        return smap[(exchange, sym)].symbol
    for (ex, _native), info in smap.items():
        if ex == exchange and info.base == sym:
            return info.symbol

    for known_quote in ("FDUSD", "USDT", "USDC", "BUSD", "BTC", "ETH"):
        if sym.endswith(known_quote) and len(sym) >= len(known_quote) + 2:
            return f"{sym[:-len(known_quote)]}-{known_quote}"
    return f"{sym}-USDT"


def _parse_announced_ts_us(row: dict[str, str]) -> int:
    for col in ("announce_ts_us", "announced_at", "timestamp", "datetime", "event_ts", "date_time"):
        val = (row.get(col) or "").strip()
        if not val:
            continue
        if val.replace(".", "", 1).isdigit():
            return epoch_to_us(val)
        return iso_to_us(val)

    date_part = (row.get("date") or "").strip()
    time_part = (row.get("hour") or row.get("time") or "00:00:00").strip()
    if not date_part:
        raise ValueError(f"No timestamp column in pump row: {row}")
    if len(time_part) == 5 and time_part[2] == ":":
        time_part = f"{time_part}:00"
    return iso_to_us(f"{date_part}T{time_part}Z")


def parse_pump_csv(
    csv_data: bytes | str,
    default_source: str = "sapienza_telegram",
) -> list[dict[str, Any]]:
    """Parse pump CSV rows into dicts matching cg.gold.pump_cases / label.v1 fields."""
    text = csv_data.decode("utf-8-sig") if isinstance(csv_data, bytes) else csv_data
    clean_lines = [
        ln for ln in text.splitlines() if ln.strip() and not ln.lstrip().startswith("#")
    ]
    if not clean_lines:
        return []

    reader = csv.DictReader(io.StringIO("\n".join(clean_lines)))
    events: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for raw_row in reader:
        row = {(k or "").strip().lower(): (v or "").strip() for k, v in raw_row.items()}
        raw_sym = row.get("symbol") or row.get("coin") or row.get("asset") or ""
        exchange = (row.get("exchange") or "binance").lower()
        if not raw_sym:
            continue

        try:
            announce_ts_us = _parse_announced_ts_us(row)
            symbol = _normalize_pump_symbol(
                raw_sym, exchange=exchange, raw_quote=row.get("quote") or row.get("pair_quote")
            )
        except ValueError:
            continue

        source = row.get("source") or row.get("group") or row.get("channel") or default_source
        explicit_id = row.get("pump_id") or row.get("id")
        if explicit_id:
            pump_id = explicit_id
        else:
            short_hash = hashlib.sha1(
                f"{exchange}:{symbol}:{announce_ts_us}:{source}".encode()
            ).hexdigest()[:12]
            pump_id = f"pump-{short_hash}"

        if pump_id in seen_ids:
            continue
        seen_ids.add(pump_id)
        events.append(
            {
                "pump_id": pump_id,
                "exchange": exchange,
                "symbol": symbol,
                "announce_ts_us": announce_ts_us,
                "source": source,
            }
        )
    return events


def ingest_pump_dataset(
    *,
    local_dir: str | None = None,
    force: bool = False,
    filename: str = "pump_telegram.csv",
    urls: tuple[str, ...] = SAPIENZA_PUMP_CSV_URLS,
    session=None,
    store: BronzeStore | None = None,
    cfg: dict | None = None,
) -> dict[str, Any]:
    import requests

    c = cfg or load_config()
    bronze = store or BronzeStore(c, local_dir=local_dir)
    key = bronze_key_pump_dataset(filename, bronze_prefix=bronze.bronze_prefix)

    if not force and bronze.exists(key):
        parsed = parse_pump_csv(bronze.get_bytes(key))
        return {"key": key, "skipped": True, "event_count": len(parsed)}

    http = session or requests.Session()
    content: bytes | None = None
    last_err: Exception | None = None
    for url in urls:
        try:
            resp = http.get(url, timeout=60)
            if resp.status_code == 404:
                continue
            resp.raise_for_status()
            content = resp.content
            break
        except requests.RequestException as exc:
            last_err = exc

    if content is None:
        raise PumpDatasetIngestError(f"Failed downloading pump dataset from {urls}: {last_err}")

    parsed = parse_pump_csv(content)
    bronze.put_bytes(key, content, content_type="text/csv")
    return {"key": key, "skipped": False, "event_count": len(parsed)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingest Sapienza pump dataset to Bronze")
    parser.add_argument("--url", default="")
    parser.add_argument("--filename", default="pump_telegram.csv")
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args(argv)

    urls = (args.url,) if args.url else SAPIENZA_PUMP_CSV_URLS
    res = ingest_pump_dataset(
        local_dir=args.local_dir, force=args.force, filename=args.filename, urls=urls
    )
    log.info(f"pump_dataset events={res['event_count']} skipped={res['skipped']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
