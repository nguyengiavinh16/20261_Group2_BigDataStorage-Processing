"""MyEtherWallet community darklist JSON ingester."""

from __future__ import annotations

import argparse
import json
import re
from typing import Any

from cg_batch.s3 import BronzeStore, bronze_key_darklist, validate_date_str
from cryptoguard_common.log import get_logger

log = get_logger("cg_batch.ingest.darklist")
MEW_DARKLIST_URL = (
    "https://raw.githubusercontent.com/MyEtherWallet/ethereum-lists/master/"
    "src/addresses/addresses-darklist.json"
)
_ETH_ADDR_RE = re.compile(r"^0x[0-9a-f]{40}$")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def parse_darklist_json(raw_data: bytes | str) -> list[dict[str, Any]]:
    text = raw_data.decode("utf-8") if isinstance(raw_data, bytes) else raw_data
    items = json.loads(text)
    results: list[dict[str, Any]] = []
    seen: set[str] = set()
    for entry in items:
        if not isinstance(entry, dict):
            continue
        addr = str(entry.get("address", "")).strip().lower()
        if not _ETH_ADDR_RE.match(addr) or addr in seen:
            continue
        seen.add(addr)
        raw_d = str(entry.get("date") or "").strip()[:10]
        results.append(
            {
                "address": addr,
                "chain": "ETH",
                "comment": str(entry.get("comment", "")).strip(),
                "date_added": raw_d if _ISO_DATE_RE.match(raw_d) else None,
            }
        )
    return results


def ingest_darklist(date_str: str, local_dir: str | None = None, force: bool = False) -> dict[str, Any]:
    import requests

    d = validate_date_str(date_str)
    store = BronzeStore(local_dir=local_dir)
    key = bronze_key_darklist(d)
    if not force and store.exists(key):
        return {"date": d, "key": key, "skipped": True}
    resp = requests.get(MEW_DARKLIST_URL, timeout=60)
    resp.raise_for_status()
    store.put_bytes(key, resp.content, content_type="application/json")
    return {"date": d, "key": key, "count": len(parse_darklist_json(resp.content))}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    log.info("darklist ingest: %s", ingest_darklist(args.date, local_dir=args.local_dir, force=args.force))


if __name__ == "__main__":
    main()
