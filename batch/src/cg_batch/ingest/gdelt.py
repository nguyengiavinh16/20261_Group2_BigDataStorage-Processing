"""GDELT 2.0 15-minute news downloader with MD5 verification and ambiguous-ticker filtering (BAT-12)."""

from __future__ import annotations

import argparse
import hashlib
import io
import re
import zipfile
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from cg_batch.bronze_store import BronzeStore, bronze_key_gdelt, validate_date_str
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger

log = get_logger("cg_batch.ingest.gdelt")

GDELT_LASTUPDATE_URL = "http://data.gdeltproject.org/gdeltv2/lastupdate.txt"
AMBIGUOUS_TICKERS = {"ONE", "MEME", "PEOPLE", "LINK", "SUI", "SUN", "NEAR", "GAS", "WIN"}
_CRYPTO_CONTEXT_RE = re.compile(
    r"\b(crypto|cryptocurrency|blockchain|bitcoin|ethereum|binance|coinbase|token|altcoin|defi|web3)\b",
    re.IGNORECASE,
)


class GdeltIngestError(RuntimeError):
    """Raised on GDELT download or MD5 verification error."""


def parse_lastupdate_txt(text: str, feed: str = "gkg") -> dict[str, Any]:
    feed_suffix_map = {
        "gkg": ".gkg.csv.zip",
        "mentions": ".mentions.csv.zip",
        "export": ".export.csv.zip",
    }
    target_suffix = feed_suffix_map.get(feed.lower())
    if target_suffix is None:
        raise ValueError(f"Invalid GDELT feed {feed!r}")

    for raw_line in text.splitlines():
        parts = raw_line.strip().split()
        if len(parts) != 3:
            continue
        size_str, md5_hex, url = parts
        filename = Path(url).name
        if filename.lower().endswith(target_suffix):
            m = re.match(r"^(\d{4})(\d{2})(\d{2})\d{6}\.", filename)
            inferred_date = f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else None
            return {
                "size": int(size_str),
                "md5": md5_hex.lower(),
                "url": url,
                "filename": filename,
                "date": inferred_date,
            }
    raise GdeltIngestError(f"Feed {feed!r} not found in lastupdate.txt")


def filter_gdelt_gkg_rows(lines: Iterable[str], symbols: Iterable[str]) -> list[dict[str, Any]]:
    clean_syms = [s.strip().upper() for s in symbols if s.strip()]
    patterns = {sym: re.compile(rf"\b{re.escape(sym)}\b", re.IGNORECASE) for sym in clean_syms}
    matched: list[dict[str, Any]] = []
    seen_urls: set[str] = set()

    for raw_line in lines:
        if not raw_line.strip():
            continue
        cols = raw_line.rstrip("\r\n").split("\t")
        if len(cols) < 5:
            continue
        doc_url = cols[4].strip()
        if not doc_url or doc_url in seen_urls:
            continue
        themes = cols[7] if len(cols) > 7 else ""
        tone_raw = cols[15] if len(cols) > 15 else ""
        tone_head = tone_raw.split(",")[0] if tone_raw else ""
        tone = float(tone_head) if tone_head.lstrip("+-").replace(".", "", 1).isdigit() else 0.0

        haystack = f"{doc_url} {themes} {' '.join(cols[7:15])}"
        has_crypto_ctx = bool(_CRYPTO_CONTEXT_RE.search(haystack))

        hits: list[str] = []
        for sym, pat in patterns.items():
            if not pat.search(haystack):
                continue
            if sym in AMBIGUOUS_TICKERS and not has_crypto_ctx:
                continue
            hits.append(sym)
        if hits:
            seen_urls.add(doc_url)
            matched.append(
                {
                    "record_id": cols[0],
                    "published_raw": cols[1],
                    "url": doc_url,
                    "matched_symbols": hits,
                    "tone": tone,
                }
            )
    return matched


def extract_mentions_from_gkg_zip(zip_bytes: bytes, symbols: Iterable[str]) -> list[dict[str, Any]]:
    with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
        for name in zf.namelist():
            with zf.open(name, "r") as fp:
                return filter_gdelt_gkg_rows(io.TextIOWrapper(fp, encoding="utf-8", errors="replace"), symbols)
    return []


def ingest_gdelt_latest(
    *,
    date_override: str | None = None,
    feed: str = "gkg",
    local_dir: str | None = None,
    force: bool = False,
    lastupdate_url: str = GDELT_LASTUPDATE_URL,
    session=None,
    store: BronzeStore | None = None,
    cfg: dict | None = None,
) -> dict[str, Any]:
    import requests

    c = cfg or load_config()
    http = session or requests.Session()
    bronze = store or BronzeStore(c, local_dir=local_dir)

    try:
        meta_resp = http.get(lastupdate_url, timeout=30)
        meta_resp.raise_for_status()
    except requests.RequestException as exc:
        raise GdeltIngestError(f"Failed fetching {lastupdate_url}: {exc}") from exc

    info = parse_lastupdate_txt(meta_resp.text, feed=feed)
    target_date = validate_date_str(date_override or info["date"] or "1970-01-01")
    key = bronze_key_gdelt(target_date, info["filename"], bronze_prefix=bronze.bronze_prefix)

    if not force and bronze.exists(key):
        return {"date": target_date, "key": key, "skipped": True, "url": info["url"]}

    try:
        zip_resp = http.get(info["url"], timeout=120)
        zip_resp.raise_for_status()
    except requests.RequestException as exc:
        raise GdeltIngestError(f"Failed downloading {info['url']}: {exc}") from exc

    actual_md5 = hashlib.md5(zip_resp.content).hexdigest().lower()
    if actual_md5 != info["md5"]:
        raise GdeltIngestError(f"MD5 mismatch for {info['filename']}: expected {info['md5']}, got {actual_md5}")

    bronze.put_bytes(key, zip_resp.content, content_type="application/zip")
    return {"date": target_date, "key": key, "skipped": False, "url": info["url"]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingest latest GDELT 2.0 archive to Bronze")
    parser.add_argument("--date", default=None)
    parser.add_argument("--feed", default="gkg", choices=("gkg", "mentions", "export"))
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args(argv)

    res = ingest_gdelt_latest(date_override=args.date, feed=args.feed, local_dir=args.local_dir, force=args.force)
    log.info(f"gdelt date={res['date']} key={res['key']} skipped={res['skipped']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
