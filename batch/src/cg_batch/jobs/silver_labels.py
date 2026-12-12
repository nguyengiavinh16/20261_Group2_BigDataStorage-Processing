"""Bronze OFAC + Darklist + Pump CSV -> cg.silver.labels (Label v1) & cg.gold.pump_cases (BAT-06)."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any

from cg_batch.bronze_store import BronzeStore, validate_date_str
from cg_batch.ingest.darklist import parse_darklist_json
from cg_batch.ingest.ofac import parse_ofac_addresses
from cg_batch.ingest.pump_dataset import parse_pump_csv
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.log import get_logger
from cryptoguard_common.timeutil import iso_to_us

log = get_logger("cg_batch.jobs.silver_labels")

_DATE_KEY_RE = re.compile(r"(\d{4}-\d{2}-\d{2})\.(xml|json)$")
OFAC_CONFIDENCE = 1.0
DARKLIST_CONFIDENCE = 0.7
PUMP_CONFIDENCE = 0.9


def _date_to_ts_us(date_str: str) -> int:
    return iso_to_us(f"{date_str}T00:00:00Z")


def make_label_id(
    source: str, entity_type: str, entity_id: str, label: str, valid_from_ts_us: int
) -> str:
    raw = f"{source}|{entity_type}|{entity_id}|{label}|{valid_from_ts_us}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()


def _build_source_timeline(
    snapshots_by_date: Mapping[str, list[dict[str, Any]]],
    *,
    source_name: str,
    label_name: str,
    confidence: float,
) -> dict[str, dict[str, Any]]:
    tracked: dict[str, dict[str, Any]] = {}
    for snap_date in sorted(snapshots_by_date):
        present: set[str] = set()
        for item in snapshots_by_date[snap_date]:
            addr = str(item["address"]).strip().lower()
            if not addr.startswith("0x") or len(addr) != 42:
                continue
            present.add(addr)
            explicit_from = item.get("valid_from") or item.get("date_added")
            if addr not in tracked:
                v_from = explicit_from if (explicit_from and explicit_from <= snap_date) else snap_date
                tracked[addr] = {
                    "entity_id": addr,
                    "label": label_name,
                    "source": source_name,
                    "confidence": confidence,
                    "valid_from": v_from,
                    "valid_to": None,
                    "meta": item,
                    "last_seen": snap_date,
                }
            else:
                tracked[addr]["valid_to"] = None
                tracked[addr]["last_seen"] = snap_date
                tracked[addr]["meta"] = item

        for addr, info in tracked.items():
            if addr not in present and info["valid_to"] is None and info["last_seen"] < snap_date:
                info["valid_to"] = snap_date

    for info in tracked.values():
        info.pop("last_seen", None)
    return tracked


def reconcile_label_snapshots(
    ofac_snapshots: Mapping[str, list[dict[str, Any]]],
    darklist_snapshots: Mapping[str, list[dict[str, Any]]],
    pump_events: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Reconcile multi-day OFAC/Darklist snapshots + pump events into validated Label v1 dicts."""
    ofac_map = _build_source_timeline(
        ofac_snapshots, source_name="ofac", label_name="sanctioned", confidence=OFAC_CONFIDENCE
    )
    dark_map = _build_source_timeline(
        darklist_snapshots, source_name="darklist", label_name="scam", confidence=DARKLIST_CONFIDENCE
    )

    records: list[dict[str, Any]] = []
    for addr in sorted(set(ofac_map) | set(dark_map)):
        o_rec = ofac_map.get(addr)
        d_rec = dark_map.get(addr)
        if o_rec:
            v_from_str = (
                min(o_rec["valid_from"], d_rec["valid_from"]) if d_rec else o_rec["valid_from"]
            )
            if d_rec and (o_rec["valid_to"] is None or d_rec["valid_to"] is None):
                v_to_str = None
            elif d_rec:
                v_to_str = max(o_rec["valid_to"], d_rec["valid_to"])
            else:
                v_to_str = o_rec["valid_to"]
            src, lbl, conf = "ofac", "sanctioned", OFAC_CONFIDENCE
            meta = {
                "sources": ["ofac", "darklist"] if d_rec else ["ofac"],
                "sdn_name": o_rec["meta"].get("sdn_name", ""),
                "party_id": o_rec["meta"].get("party_id", ""),
            }
        else:
            assert d_rec is not None
            v_from_str = d_rec["valid_from"]
            v_to_str = d_rec["valid_to"]
            src, lbl, conf = "darklist", "scam", DARKLIST_CONFIDENCE
            meta = {"sources": ["darklist"], "comment": d_rec["meta"].get("comment", "")}

        v_from_us = _date_to_ts_us(v_from_str)
        v_to_us = _date_to_ts_us(v_to_str) if v_to_str else None
        rec = {
            "schema_version": "1.0",
            "label_id": make_label_id(src, "wallet", addr, lbl, v_from_us),
            "entity_type": "wallet",
            "entity_id": addr,
            "label": lbl,
            "source": src,
            "confidence": conf,
            "valid_from_ts_us": v_from_us,
            "valid_to_ts_us": v_to_us,
            "metadata": meta,
        }
        validate(rec, "label.v1")
        records.append(rec)

    for ev in pump_events or []:
        entity_id = f"{ev['symbol']}:{ev['exchange']}:{ev['announce_ts_us']}"
        v_from_us = int(ev["announce_ts_us"])
        rec = {
            "schema_version": "1.0",
            "label_id": make_label_id("pump_dataset", "pump_event", entity_id, "pump", v_from_us),
            "entity_type": "pump_event",
            "entity_id": entity_id,
            "label": "pump",
            "source": "pump_dataset",
            "confidence": PUMP_CONFIDENCE,
            "valid_from_ts_us": v_from_us,
            "valid_to_ts_us": None,
            "metadata": {"pump_id": ev["pump_id"], "group": ev["source"]},
        }
        validate(rec, "label.v1")
        records.append(rec)

    return records


def run_silver_labels(
    date_str: str,
    *,
    local_dir: str | None = None,
    cfg: dict | None = None,
) -> int:
    c = cfg or load_config()
    max_date = validate_date_str(date_str)
    store = BronzeStore(c, local_dir=local_dir)

    ofac_snaps: dict[str, list[dict[str, Any]]] = {}
    for k in store.list_keys(f"{store.bronze_prefix}/ofac/"):
        m = _DATE_KEY_RE.search(k)
        if m and m.group(2) == "xml" and m.group(1) <= max_date:
            ofac_snaps[m.group(1)] = parse_ofac_addresses(store.get_bytes(k))

    dark_snaps: dict[str, list[dict[str, Any]]] = {}
    for k in store.list_keys(f"{store.bronze_prefix}/darklist/"):
        m = _DATE_KEY_RE.search(k)
        if m and m.group(2) == "json" and m.group(1) <= max_date:
            dark_snaps[m.group(1)] = parse_darklist_json(store.get_bytes(k))

    pump_events: list[dict[str, Any]] = []
    for k in store.list_keys(f"{store.bronze_prefix}/pump_dataset/"):
        if k.lower().endswith(".csv"):
            pump_events.extend(parse_pump_csv(store.get_bytes(k)))

    merged = reconcile_label_snapshots(ofac_snaps, dark_snaps, pump_events)
    if not merged:
        return 0

    spark = get_spark(f"cg-silver-labels-{max_date}", c)
    spark_rows = [
        {
            "label_id": r["label_id"],
            "entity_type": r["entity_type"],
            "entity_id": r["entity_id"],
            "label": r["label"],
            "source": r["source"],
            "confidence": r["confidence"],
            "valid_from_ts_us": r["valid_from_ts_us"],
            "valid_to_ts_us": r["valid_to_ts_us"],
            "metadata_json": json.dumps(r["metadata"], ensure_ascii=False),
        }
        for r in merged
    ]
    df = spark.createDataFrame(spark_rows)
    df.createOrReplaceTempView("_stg_silver_labels")
    spark.sql(
        """
        MERGE INTO cg.silver.labels AS t
        USING _stg_silver_labels AS s
        ON t.label_id = s.label_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    return len(merged)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Bronze labels -> cg.silver.labels")
    parser.add_argument("--date", required=True)
    parser.add_argument("--local-dir", default=None)
    args = parser.parse_args(argv)
    run_silver_labels(args.date, local_dir=args.local_dir)


if __name__ == "__main__":
    main()
