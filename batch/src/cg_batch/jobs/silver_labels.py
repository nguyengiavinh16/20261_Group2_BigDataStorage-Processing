"""Fuse OFAC + MEW Darklist snapshots into cg.silver.labels (Label v1)."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from typing import Any

from cg_batch.ingest.darklist import parse_darklist_json
from cg_batch.ingest.ofac import parse_ofac_addresses
from cg_batch.s3 import BronzeStore, validate_date_str
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.timeutil import iso_to_us

_DATE_RE = re.compile(r"date=(\d{4}-\d{2}-\d{2})/")


def fuse_label_snapshots(date_str: str, local_dir: str | None = None) -> list[dict[str, Any]]:
    d = validate_date_str(date_str)
    store = BronzeStore(local_dir=local_dir)
    rows: list[dict[str, Any]] = []
    for k in store.list_keys("ofac/"):
        m = _DATE_RE.search(k)
        if m and m.group(1) <= d and k.endswith(".xml"):
            for item in parse_ofac_addresses(store.get_bytes(k)):
                vf = item.get("valid_from") or m.group(1)
                rows.append(
                    {
                        "label_id": hashlib.sha1(f"ofac:{item['address']}".encode()).hexdigest()[:16],
                        "entity_type": "wallet",
                        "entity_id": item["address"],
                        "label": "sanctioned",
                        "source": "ofac",
                        "confidence": 1.0,
                        "valid_from_ts_us": iso_to_us(f"{vf}T00:00:00Z"),
                        "valid_to_ts_us": None,
                        "metadata_json": json.dumps(item),
                    }
                )
    for k in store.list_keys("darklist/"):
        m = _DATE_RE.search(k)
        if m and m.group(1) <= d and k.endswith(".json"):
            for item in parse_darklist_json(store.get_bytes(k)):
                vf = item.get("date_added") or m.group(1)
                rows.append(
                    {
                        "label_id": hashlib.sha1(f"darklist:{item['address']}".encode()).hexdigest()[:16],
                        "entity_type": "wallet",
                        "entity_id": item["address"],
                        "label": "scam",
                        "source": "darklist",
                        "confidence": 0.6,
                        "valid_from_ts_us": iso_to_us(f"{vf}T00:00:00Z"),
                        "valid_to_ts_us": None,
                        "metadata_json": json.dumps(item),
                    }
                )
    return rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--local-dir", default=None)
    args = parser.parse_args()
    rows = fuse_label_snapshots(args.date, local_dir=args.local_dir)
    if rows:
        spark = get_spark(f"cg-silver-labels-{args.date}", load_config())
        spark.createDataFrame(rows).writeTo("cg.silver.labels").overwritePartitions()


if __name__ == "__main__":
    main()
