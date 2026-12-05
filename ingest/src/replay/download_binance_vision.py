"""Download daily spot trade archives from data.binance.vision with SHA-256 verification."""

from __future__ import annotations

import argparse
import hashlib
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger

BINANCE_VISION_BASE = "https://data.binance.vision/data/spot/daily/trades"


def iter_dates(start_str: str, end_str: str) -> list[str]:
    """Return inclusive list of YYYY-MM-DD strings between start_str and end_str."""
    d_start = datetime.strptime(start_str, "%Y-%m-%d").date()
    d_end = datetime.strptime(end_str, "%Y-%m-%d").date()
    if d_end < d_start:
        raise ValueError(f"end_date ({end_str}) < start_date ({start_str})")
    days: list[str] = []
    cur: date = d_start
    while cur <= d_end:
        days.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)
    return days


def sha256_of_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest().lower()


def parse_checksum_text(text: str) -> str:
    parts = text.strip().split()
    if not parts or len(parts[0]) != 64:
        raise ValueError(f"Invalid CHECKSUM content: {text!r}")
    return parts[0].lower()


def build_trade_zip_url(symbol: str, day_str: str, base_url: str = BINANCE_VISION_BASE) -> str:
    sym = symbol.upper()
    return f"{base_url.rstrip('/')}/{sym}/{sym}-trades-{day_str}.zip"


def download_one_day(
    client: Any,
    symbol: str,
    day_str: str,
    out_root: Path,
    *,
    verify_checksum: bool = True,
    log: Any = None,
) -> Path | None:
    """Download one day's trade zip and verify its SHA-256 checksum; return None on 404."""
    sym = symbol.upper()
    dest_dir = out_root / "trades" / f"symbol={sym}" / f"date={day_str}"
    zip_name = f"{sym}-trades-{day_str}.zip"
    zip_path = dest_dir / zip_name
    chk_path = dest_dir / f"{zip_name}.CHECKSUM"
    zip_url = build_trade_zip_url(sym, day_str)
    chk_url = f"{zip_url}.CHECKSUM"

    if zip_path.exists():
        if not verify_checksum:
            return zip_path
        if chk_path.exists():
            expected = parse_checksum_text(chk_path.read_text(encoding="utf-8"))
            if sha256_of_file(zip_path) == expected:
                return zip_path

    dest_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_dir / f"{zip_name}.part"

    with client.stream("GET", zip_url) as resp:
        if resp.status_code == 404:
            if log:
                log.warning("Binance Vision 404: %s", zip_url)
            return None
        resp.raise_for_status()
        with tmp_path.open("wb") as fh:
            for chunk in resp.iter_bytes(chunk_size=1024 * 256):
                fh.write(chunk)

    if verify_checksum:
        chk_resp = client.get(chk_url)
        chk_resp.raise_for_status()
        chk_text = chk_resp.text
        expected_hash = parse_checksum_text(chk_text)
        actual_hash = sha256_of_file(tmp_path)
        if actual_hash != expected_hash:
            tmp_path.unlink(missing_ok=True)
            raise RuntimeError(
                f"SHA-256 mismatch for {zip_name}: expected {expected_hash}, got {actual_hash}"
            )
        chk_path.write_text(chk_text, encoding="utf-8")

    tmp_path.replace(zip_path)
    if log:
        log.info("downloaded %s (%.2f MB)", zip_path, zip_path.stat().st_size / (1024 * 1024))
    return zip_path


def main() -> None:
    import httpx

    cfg = load_config()
    budget = cfg.get("data_budget", {})
    max_days = int(budget.get("max_days_history", 30))
    max_syms = int(budget.get("max_symbols", 20))

    parser = argparse.ArgumentParser(description="Download Binance Vision spot trade zips.")
    parser.add_argument("--symbols", required=True, help="Comma-separated native symbols, e.g. PEPEUSDT,BTCUSDT")
    parser.add_argument("--date", default="")
    parser.add_argument("--start-date", default="")
    parser.add_argument("--end-date", default="")
    parser.add_argument("--out-dir", default="data/binance_vision")
    parser.add_argument("--skip-checksum", action="store_true")
    args = parser.parse_args()

    log = get_logger("replay.download_binance_vision")
    if args.date:
        dates = [args.date]
    elif args.start_date and args.end_date:
        dates = iter_dates(args.start_date, args.end_date)
    elif args.start_date:
        dates = [args.start_date]
    else:
        parser.error("Provide --date or --start-date/--end-date")
        return

    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()][:max_syms]
    dates = dates[:max_days]
    out_root = Path(args.out_dir)

    downloaded = 0
    missing = 0
    with httpx.Client(timeout=60.0, follow_redirects=True) as client:
        for sym in symbols:
            for day_str in dates:
                if download_one_day(
                    client, sym, day_str, out_root, verify_checksum=not args.skip_checksum, log=log
                ):
                    downloaded += 1
                else:
                    missing += 1
    log.info("download summary: ok=%d missing_404=%d", downloaded, missing)


if __name__ == "__main__":
    main()
