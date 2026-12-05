"""GDELT 2.0 15-minute news ingester and crypto ticker filter (pushing news:gdelt:<ASSET> to Redis)."""

from __future__ import annotations

import argparse
import io
import json
import re
import zipfile
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from cg_batch.s3 import BronzeStore, bronze_key_gdelt, validate_date_str
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger

log = get_logger("cg_batch.ingest.gdelt")
GDELT_LASTUPDATE_URL = "http://data.gdeltproject.org/gdeltv2/lastupdate.txt"
AMBIGUOUS_TICKERS = {"ONE", "MEME", "PEOPLE", "LINK", "SUI", "SUN", "NEAR", "GAS", "WIN"}
_CRYPTO_CONTEXT_RE = re.compile(
    r"\b(crypto|cryptocurrency|blockchain|bitcoin|ethereum|binance|coinbase|token|altcoin|defi|web3)\b",
    re.IGNORECASE,
)


def parse_lastupdate_txt(text: str, feed: str = "gkg") -> dict[str, Any]:
    suffix = f".{feed.lower()}.csv.zip"
    for line in text.splitlines():
        parts = line.strip().split()
        if len(parts) != 3:
            continue
        size_s, md5_s, url = parts
        fname = Path(url).name
        if fname.lower().endswith(suffix):
            m = re.match(r"^(\d{4})(\d{2})(\d{2})\d{6}\.", fname)
            d = f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else None
            return {"size": int(size_s), "md5": md5_s.lower(), "url": url, "filename": fname, "date": d}
    raise RuntimeError(f"GDELT feed {feed!r} not found in lastupdate.txt")


def filter_gdelt_gkg_rows(lines: Iterable[str], symbols: Iterable[str]) -> list[dict[str, Any]]:
    clean_syms = [s.strip().upper() for s in symbols if s.strip()]
    patterns = {sym: re.compile(rf"\b{re.escape(sym)}\b", re.IGNORECASE) for sym in clean_syms}
    matched: list[dict[str, Any]] = []
    for raw in lines:
        if not raw.strip():
            continue
        cols = raw.rstrip("\r\n").split("\t")
        if len(cols) < 5:
            continue
        doc_url = cols[4].strip()
        themes = cols[7] if len(cols) > 7 else ""
        haystack = f"{doc_url} {themes}"
        has_ctx = bool(_CRYPTO_CONTEXT_RE.search(haystack))
        hits = [
            sym
            for sym, pat in patterns.items()
            if pat.search(haystack) and (sym not in AMBIGUOUS_TICKERS or has_ctx)
        ]
        if hits:
            matched.append({"record_id": cols[0], "pub_ts": cols[1], "url": doc_url, "assets": hits})
    return matched


def ingest_gdelt_latest(
    *,
    local_dir: str | None = None,
    push_redis: bool = True,
    ttl_seconds: int = 7200,
) -> dict[str, Any]:
    import requests

    cfg = load_config()
    assets = sorted({s.split("-")[0] for s in cfg["symbols"]["watchlist"]})
    txt = requests.get(GDELT_LASTUPDATE_URL, timeout=30).text
    info = parse_lastupdate_txt(txt, "gkg")
    zip_bytes = requests.get(info["url"], timeout=60).content
    store = BronzeStore(local_dir=local_dir, cfg=cfg)
    d = validate_date_str(info["date"] or "2026-01-01")
    store.put_bytes(bronze_key_gdelt(d, info["filename"]), zip_bytes, content_type="application/zip")

    counts: dict[str, int] = {}
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for name in zf.namelist():
            with zf.open(name) as fh:
                rows = filter_gdelt_gkg_rows(io.TextIOWrapper(fh, encoding="utf-8", errors="replace"), assets)
                for row in rows:
                    for a in row["assets"]:
                        counts[a] = counts.get(a, 0) + 1

    if push_redis and counts:
        import redis  # type: ignore[import-untyped]

        r = redis.Redis.from_url(cfg["redis"]["url"], decode_responses=True)
        for asset, cnt in counts.items():
            r.set(f"news:gdelt:{asset}", json.dumps({"article_count": cnt}), ex=ttl_seconds)
    return {"filename": info["filename"], "assets": counts}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--no-redis", action="store_true")
    args = parser.parse_args()
    log.info("gdelt ingest: %s", ingest_gdelt_latest(local_dir=args.local_dir, push_redis=not args.no_redis))


if __name__ == "__main__":
    main()
