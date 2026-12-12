"""MyEtherWallet darklist JSON downloader & parser (BAT-06)."""

from __future__ import annotations

import argparse
import json
import re
from typing import Any

from cg_batch.bronze_store import BronzeStore, bronze_key_darklist, validate_date_str
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger

log = get_logger("cg_batch.ingest.darklist")

MEW_DARKLIST_URL = (
    "https://raw.githubusercontent.com/MyEtherWallet/ethereum-lists/master/"
    "src/addresses/addresses-darklist.json"
)
_ETH_ADDR_RE = re.compile(r"^0x[0-9a-f]{40}$")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class DarklistIngestError(RuntimeError):
    """Raised on darklist download or parse error."""


def _normalize_date(raw_date: Any) -> str | None:
    if not raw_date:
        return None
    s = str(raw_date).strip()[:10]
    return s if _ISO_DATE_RE.match(s) else None


def parse_darklist_json(raw_data: bytes | str) -> list[dict[str, Any]]:
    text = raw_data.decode("utf-8") if isinstance(raw_data, bytes) else raw_data
    try:
        items = json.loads(text)
    except json.JSONDecodeError as exc:
        raise DarklistIngestError(f"Invalid darklist JSON: {exc}") from exc
    if not isinstance(items, list):
        raise DarklistIngestError("Darklist JSON must be an array")

    results: list[dict[str, Any]] = []
    seen: set[str] = set()
    for entry in items:
        if not isinstance(entry, dict):
            continue
        addr = str(entry.get("address", "")).strip().lower()
        if not _ETH_ADDR_RE.match(addr) or addr in seen:
            continue
        seen.add(addr)
        results.append(
            {
                "address": addr,
                "chain": "ETH",
                "comment": str(entry.get("comment", "")).strip(),
                "date_added": _normalize_date(entry.get("date")),
            }
        )
    return results


def ingest_darklist(
    date_str: str,
    *,
    local_dir: str | None = None,
    force: bool = False,
    url: str = MEW_DARKLIST_URL,
    session=None,
    store: BronzeStore | None = None,
    cfg: dict | None = None,
) -> dict[str, Any]:
    import requests

    c = cfg or load_config()
    d = validate_date_str(date_str)
    bronze = store or BronzeStore(c, local_dir=local_dir)
    key = bronze_key_darklist(d, bronze_prefix=bronze.bronze_prefix)

    if not force and bronze.exists(key):
        parsed = parse_darklist_json(bronze.get_bytes(key))
        return {"date": d, "key": key, "skipped": True, "address_count": len(parsed)}

    http = session or requests.Session()
    try:
        resp = http.get(url, timeout=60)
        resp.raise_for_status()
    except requests.RequestException as exc:
        raise DarklistIngestError(f"Failed downloading darklist from {url}: {exc}") from exc

    parsed = parse_darklist_json(resp.content)
    bronze.put_bytes(key, resp.content, content_type="application/json")
    return {"date": d, "key": key, "skipped": False, "address_count": len(parsed)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingest MEW darklist JSON to Bronze")
    parser.add_argument("--date", required=True)
    parser.add_argument("--url", default=MEW_DARKLIST_URL)
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args(argv)

    res = ingest_darklist(args.date, local_dir=args.local_dir, force=args.force, url=args.url)
    log.info(f"darklist date={res['date']} addresses={res['address_count']} skipped={res['skipped']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
