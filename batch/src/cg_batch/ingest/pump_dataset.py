"""Sapienza Telegram pump-and-dump dataset ingester and normalizer."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
from typing import Any

from cg_batch.s3 import BronzeStore, bronze_key_pump_dataset
from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import epoch_to_us, iso_to_us, us_to_iso

log = get_logger("cg_batch.ingest.pump_dataset")
SAPIENZA_PUMP_CSV_URLS = (
    "https://raw.githubusercontent.com/SystemsLab-Sapienza/pump-and-dump-dataset/master/pump_telegram.csv",
    "https://raw.githubusercontent.com/SystemsLab-Sapienza/pump-and-dump-dataset/main/pump_telegram.csv",
)


def parse_pump_csv(raw_csv: bytes | str) -> list[dict[str, Any]]:
    text = raw_csv.decode("utf-8", errors="replace") if isinstance(raw_csv, bytes) else raw_csv
    rows: list[dict[str, Any]] = []
    for row in csv.DictReader(io.StringIO(text)):
        sym = str(row.get("symbol") or row.get("coin") or "").strip().upper().lstrip("$")
        if not sym:
            continue
        if "-" not in sym:
            sym = f"{sym}-USDT"
        ex = str(row.get("exchange") or "binance").strip().lower()
        ts_raw = ""
        for col in ("announced_at", "timestamp", "datetime", "event_ts"):
            if (row.get(col) or "").strip():
                ts_raw = row[col].strip()
                break
        if not ts_raw and (row.get("date") or "").strip():
            ts_raw = f"{row['date'].strip()}T{(row.get('hour') or '00:00:00').strip()}Z"
        if not ts_raw:
            continue
        ts_us = epoch_to_us(ts_raw) if ts_raw.replace(".", "", 1).isdigit() else iso_to_us(ts_raw)
        pid = hashlib.sha1(f"{ex}:{sym}:{ts_us}".encode()).hexdigest()[:16]
        rows.append(
            {
                "pump_id": pid,
                "exchange": ex,
                "symbol": sym,
                "announce_ts_us": ts_us,
                "announced_at": us_to_iso(ts_us),
                "source": "sapienza_telegram",
            }
        )
    return rows


def ingest_pump_dataset(local_dir: str | None = None, force: bool = False) -> dict[str, Any]:
    import requests

    store = BronzeStore(local_dir=local_dir)
    key = bronze_key_pump_dataset()
    if not force and store.exists(key):
        return {"key": key, "skipped": True}
    for url in SAPIENZA_PUMP_CSV_URLS:
        resp = requests.get(url, timeout=60)
        if resp.status_code == 200:
            store.put_bytes(key, resp.content, content_type="text/csv")
            return {"key": key, "count": len(parse_pump_csv(resp.content))}
    raise RuntimeError("Failed to download Sapienza pump-and-dump dataset")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    log.info("pump_dataset ingest: %s", ingest_pump_dataset(local_dir=args.local_dir, force=args.force))


if __name__ == "__main__":
    main()
