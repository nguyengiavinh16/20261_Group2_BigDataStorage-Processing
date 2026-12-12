"""Batch ingest from data.binance.vision (trades + klines_1m) to Bronze with SHA-256 verification (BAT-03)."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import zipfile
from typing import Any

from cg_batch.bronze_store import (
    BronzeStore,
    bronze_key_binance_vision,
    enforce_data_budget,
    validate_date_str,
)
from cryptoguard_common.binance_vision import trade_row_to_canonical
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger
from cryptoguard_common.reference import native_symbols
from cryptoguard_common.timeutil import now_us

log = get_logger("cg_batch.ingest.binance_vision")

BINANCE_VISION_BASE_URL = "https://data.binance.vision/data/spot/daily"


class ChecksumMismatchError(RuntimeError):
    """Raised when SHA-256 of downloaded zip does not match .CHECKSUM."""


class IngestNetworkError(RuntimeError):
    """Raised on network or HTTP error downloading binance.vision files."""


def build_binance_vision_url(
    dataset: str,
    native_symbol: str,
    date_str: str,
    base_url: str = BINANCE_VISION_BASE_URL,
) -> str:
    d = validate_date_str(date_str)
    sym = native_symbol.strip().upper()
    root = base_url.rstrip("/")
    if dataset == "trades":
        return f"{root}/trades/{sym}/{sym}-trades-{d}.zip"
    if dataset == "klines_1m":
        return f"{root}/klines/{sym}/1m/{sym}-1m-{d}.zip"
    raise ValueError(f"Unsupported dataset: {dataset!r}")


def parse_checksum_text(checksum_text: str) -> str:
    tokens = checksum_text.strip().split()
    if not tokens:
        raise ChecksumMismatchError("Empty .CHECKSUM file")
    digest = tokens[0].strip().lower()
    if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise ChecksumMismatchError(f"Invalid SHA-256 digest in .CHECKSUM: {digest!r}")
    return digest


def verify_sha256(payload: bytes, checksum_text: str) -> str:
    expected = parse_checksum_text(checksum_text)
    actual = hashlib.sha256(payload).hexdigest().lower()
    if actual != expected:
        raise ChecksumMismatchError(f"SHA-256 mismatch: expected {expected}, got {actual}")
    return actual


def parse_binance_trades_zip(
    zip_bytes: bytes,
    native_symbol: str,
    *,
    ingest_ts_us: int | None = None,
) -> list[dict[str, Any]]:
    """Parse a binance.vision daily trades zip into CanonicalTrade v1 dicts."""
    ing_us = ingest_ts_us if ingest_ts_us is not None else now_us()
    records: list[dict[str, Any]] = []
    with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
        for name in [n for n in zf.namelist() if n.lower().endswith(".csv")]:
            with zf.open(name, "r") as fp:
                reader = csv.reader(io.TextIOWrapper(fp, encoding="utf-8"))
                for row in reader:
                    if not row or not row[0].strip().isdigit():
                        continue
                    records.append(trade_row_to_canonical(row, native_symbol, ingest_ts_us=ing_us))
    return records


def ingest_binance_vision_day(
    date_str: str,
    *,
    symbols: list[str] | None = None,
    datasets: tuple[str, ...] = ("trades", "klines_1m"),
    local_dir: str | None = None,
    force: bool = False,
    base_url: str = BINANCE_VISION_BASE_URL,
    session=None,
    store: BronzeStore | None = None,
    cfg: dict | None = None,
) -> dict[str, Any]:
    import requests

    c = cfg or load_config()
    d = validate_date_str(date_str)
    target_symbols = (
        [s.strip().upper() for s in symbols]
        if symbols
        else native_symbols("binance", c["symbols"]["watchlist"])
    )
    enforce_data_budget(c, symbols=target_symbols)

    bronze = store or BronzeStore(c, local_dir=local_dir)
    http = session or requests.Session()
    downloaded: list[str] = []
    skipped: list[str] = []
    missing: list[dict[str, str]] = []

    for dataset in datasets:
        for sym in target_symbols:
            key = bronze_key_binance_vision(dataset, sym, d, bronze_prefix=bronze.bronze_prefix)
            if not force and bronze.exists(key):
                skipped.append(key)
                continue

            zip_url = build_binance_vision_url(dataset, sym, d, base_url=base_url)
            chk_url = f"{zip_url}.CHECKSUM"
            try:
                zip_resp = http.get(zip_url, timeout=60)
            except requests.RequestException as exc:
                raise IngestNetworkError(f"Network error for {zip_url}: {exc}") from exc

            if zip_resp.status_code == 404:
                missing.append({"dataset": dataset, "symbol": sym, "date": d, "url": zip_url})
                continue
            if zip_resp.status_code >= 400:
                raise IngestNetworkError(f"HTTP {zip_resp.status_code} for {zip_url}")

            try:
                chk_resp = http.get(chk_url, timeout=60)
            except requests.RequestException as exc:
                raise IngestNetworkError(f"Network error for {chk_url}: {exc}") from exc
            if chk_resp.status_code == 404:
                raise ChecksumMismatchError(f"Missing .CHECKSUM for {zip_url}")
            if chk_resp.status_code >= 400:
                raise IngestNetworkError(f"HTTP {chk_resp.status_code} for {chk_url}")

            verify_sha256(zip_resp.content, chk_resp.text)
            bronze.put_bytes(key, zip_resp.content, content_type="application/zip")
            downloaded.append(key)

    return {"date": d, "downloaded": downloaded, "skipped": skipped, "missing": missing}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingest data.binance.vision daily files to Bronze")
    parser.add_argument("--date", required=True)
    parser.add_argument("--symbols", default="")
    parser.add_argument("--datasets", default="trades,klines_1m")
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args(argv)

    syms = [s for s in args.symbols.split(",") if s.strip()] or None
    dsets = tuple(d.strip() for d in args.datasets.split(",") if d.strip())
    summary = ingest_binance_vision_day(
        args.date, symbols=syms, datasets=dsets, local_dir=args.local_dir, force=args.force
    )
    log.info(
        f"binance_vision date={summary['date']} downloaded={len(summary['downloaded'])} "
        f"skipped={len(summary['skipped'])} missing={len(summary['missing'])}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
