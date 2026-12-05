"""Batch Binance Vision daily trade/kline archive ingester into Bronze."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import zipfile
from collections.abc import Iterator
from typing import Any

from cg_batch.s3 import BronzeStore, bronze_key_binance_vision, validate_date_str
from cryptoguard_common.binance_vision import trade_row_to_canonical
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger
from cryptoguard_common.reference import native_symbols
from cryptoguard_common.timeutil import now_us

log = get_logger("cg_batch.ingest.binance_vision")
BINANCE_VISION_BASE_URL = "https://data.binance.vision/data/spot/daily"


def verify_sha256(zip_bytes: bytes, checksum_text: str) -> bool:
    expected = checksum_text.strip().split()[0].lower()
    return hashlib.sha256(zip_bytes).hexdigest().lower() == expected


def parse_binance_trades_zip(
    zip_bytes: bytes,
    native_symbol: str,
    *,
    ingest_ts_us: int | None = None,
) -> Iterator[dict[str, Any]]:
    ts = ingest_ts_us if ingest_ts_us is not None else now_us()
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for name in sorted(n for n in zf.namelist() if n.lower().endswith(".csv")):
            with zf.open(name) as fh:
                for row in csv.reader(io.TextIOWrapper(fh, encoding="utf-8")):
                    if row and row[0].strip().isdigit():
                        yield trade_row_to_canonical(row, native_symbol.upper(), ingest_ts_us=ts)


def ingest_binance_vision_day(
    date_str: str,
    *,
    dataset: str = "trades",
    symbols: list[str] | None = None,
    local_dir: str | None = None,
    force: bool = False,
) -> dict[str, Any]:
    import requests

    d = validate_date_str(date_str)
    cfg = load_config()
    syms = symbols or native_symbols("binance", cfg["symbols"]["watchlist"])
    syms = syms[: int(cfg.get("data_budget", {}).get("max_symbols", 20))]
    store = BronzeStore(local_dir=local_dir, cfg=cfg)
    http = requests.Session()
    saved, missing = [], []
    middle = "trades" if dataset == "trades" else "1m"
    for sym in syms:
        key = bronze_key_binance_vision(dataset, sym, d)
        if not force and store.exists(key):
            saved.append(key)
            continue
        url = f"{BINANCE_VISION_BASE_URL}/{dataset}/{sym}/{sym}-{middle}-{d}.zip"
        resp = http.get(url, timeout=60)
        if resp.status_code == 404:
            missing.append(sym)
            continue
        resp.raise_for_status()
        chk = http.get(f"{url}.CHECKSUM", timeout=30)
        chk.raise_for_status()
        if not verify_sha256(resp.content, chk.text):
            raise RuntimeError(f"SHA-256 mismatch for {url}")
        store.put_bytes(key, resp.content, content_type="application/zip")
        saved.append(key)
    return {"date": d, "dataset": dataset, "saved": saved, "missing": missing}


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest Binance Vision daily zips into Bronze.")
    parser.add_argument("--date", required=True)
    parser.add_argument("--dataset", choices=["trades", "klines_1m"], default="trades")
    parser.add_argument("--symbols", default="")
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    syms = [s.strip().upper() for s in args.symbols.split(",") if s.strip()] or None
    res = ingest_binance_vision_day(
        args.date, dataset=args.dataset, symbols=syms, local_dir=args.local_dir, force=args.force
    )
    log.info("binance_vision ingest: %s", res)


if __name__ == "__main__":
    main()
