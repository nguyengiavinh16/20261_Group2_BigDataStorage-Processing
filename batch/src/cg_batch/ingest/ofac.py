"""OFAC SDN XML sanctions ingester + namespace-agnostic wallet address parser."""

from __future__ import annotations

import argparse
import re
from typing import Any
from xml.etree.ElementTree import Element

from cg_batch.s3 import BronzeStore, bronze_key_ofac, validate_date_str
from cryptoguard_common.log import get_logger

log = get_logger("cg_batch.ingest.ofac")
OFAC_SDN_ADVANCED_URL = (
    "https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/SDN_ADVANCED.XML"
)
_EVM_CHAINS = {"ETH", "USDT", "USDC", "ARB", "BSC", "MATIC", "DAI", "ERC20", "BASE", "OP"}


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[1] if "}" in tag else tag


def _extract_chain(label: str) -> str | None:
    cleaned = " ".join(label.strip().split())
    if not cleaned.lower().startswith("digital currency address"):
        return None
    parts = re.split(r"[-–—:]", cleaned, maxsplit=1)
    return parts[1].strip().upper() if len(parts) == 2 and parts[1].strip() else "UNKNOWN"


def _extract_date(elem: Element) -> str | None:
    years = [
        (s.text or "").strip().zfill(4)
        for s in elem.iter()
        if _local_name(s.tag) == "Year" and (s.text or "").strip().isdigit()
    ]
    months = [
        (s.text or "").strip().zfill(2)
        for s in elem.iter()
        if _local_name(s.tag) == "Month" and (s.text or "").strip().isdigit()
    ]
    days = [
        (s.text or "").strip().zfill(2)
        for s in elem.iter()
        if _local_name(s.tag) == "Day" and (s.text or "").strip().isdigit()
    ]
    return f"{years[0]}-{months[0]}-{days[0]}" if years and months and days else None


def parse_ofac_addresses(xml_bytes: bytes | str) -> list[dict[str, Any]]:
    from defusedxml import ElementTree as DefusedET  # type: ignore[import-untyped]

    raw = xml_bytes.encode("utf-8") if isinstance(xml_bytes, str) else xml_bytes
    root = DefusedET.fromstring(raw)

    feature_types: dict[str, str] = {}
    for el in root.iter():
        if _local_name(el.tag) == "FeatureType":
            fid = el.attrib.get("ID") or el.attrib.get("id")
            chain = _extract_chain(el.text or "")
            if fid and chain:
                feature_types[fid] = chain

    results: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for party in root.iter():
        if _local_name(party.tag) != "DistinctParty":
            continue
        party_id = party.attrib.get("FixedRef", "")
        name_parts = [
            (s.text or "").strip()
            for s in party.iter()
            if _local_name(s.tag) == "NamePartValue" and (s.text or "").strip()
        ]
        sdn_name = " ".join(name_parts) if name_parts else "UNKNOWN_SDN"
        for feat in party.iter():
            if _local_name(feat.tag) != "Feature":
                continue
            chain = feature_types.get(feat.attrib.get("FeatureTypeID", ""))
            if not chain:
                continue
            for fv in feat.iter():
                if _local_name(fv.tag) != "FeatureVersion":
                    continue
                valid_from = _extract_date(fv)
                for vd in fv.iter():
                    if _local_name(vd.tag) == "VersionDetail" and (vd.text or "").strip():
                        addr = (vd.text or "").strip()
                        if addr.lower().startswith(("0x", "bc1")) or chain in _EVM_CHAINS:
                            addr = addr.lower()
                        if (addr, chain) not in seen:
                            seen.add((addr, chain))
                            results.append(
                                {
                                    "address": addr,
                                    "chain": chain,
                                    "sdn_name": sdn_name,
                                    "party_id": party_id,
                                    "valid_from": valid_from,
                                }
                            )
    return results


def ingest_ofac(date_str: str, local_dir: str | None = None, force: bool = False) -> dict[str, Any]:
    import requests

    d = validate_date_str(date_str)
    store = BronzeStore(local_dir=local_dir)
    key = bronze_key_ofac(d)
    if not force and store.exists(key):
        return {"date": d, "key": key, "skipped": True}
    resp = requests.get(OFAC_SDN_ADVANCED_URL, timeout=120)
    resp.raise_for_status()
    store.put_bytes(key, resp.content, content_type="application/xml")
    return {"date": d, "key": key, "count": len(parse_ofac_addresses(resp.content))}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    log.info("ofac ingest: %s", ingest_ofac(args.date, local_dir=args.local_dir, force=args.force))


if __name__ == "__main__":
    main()
