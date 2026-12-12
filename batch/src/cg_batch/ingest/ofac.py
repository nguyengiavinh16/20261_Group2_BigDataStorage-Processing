"""OFAC SDN XML downloader & namespace-agnostic digital currency address parser (BAT-06)."""

from __future__ import annotations

import argparse
import re
from typing import Any
from xml.etree.ElementTree import Element

from defusedxml import ElementTree as DefusedET

from cg_batch.bronze_store import BronzeStore, bronze_key_ofac, validate_date_str
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger

log = get_logger("cg_batch.ingest.ofac")

OFAC_SDN_ADVANCED_URL = (
    "https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/SDN_ADVANCED.XML"
)
_DIGITAL_CURRENCY_PREFIX = "digital currency address"
_EVM_CHAINS = {"ETH", "USDT", "USDC", "ARB", "BSC", "MATIC", "DAI", "ERC20", "BASE", "OP"}


class OfacIngestError(RuntimeError):
    """Raised on OFAC download or parse error."""


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[1] if "}" in tag else tag


def _normalize_address(address: str, chain: str) -> str:
    addr = address.strip()
    if addr.lower().startswith("0x") or addr.lower().startswith("bc1") or chain.upper() in _EVM_CHAINS:
        return addr.lower()
    return addr


def _extract_chain_from_label(label: str) -> str | None:
    cleaned = " ".join(label.strip().split())
    if not cleaned.lower().startswith(_DIGITAL_CURRENCY_PREFIX):
        return None
    parts = re.split(r"[-–—:]", cleaned, maxsplit=1)
    if len(parts) == 2 and parts[1].strip():
        return parts[1].strip().upper()
    return "UNKNOWN"


def _extract_date_from_element(elem: Element) -> str | None:
    years, months, days = [], [], []
    for sub in elem.iter():
        lname = _local_name(sub.tag)
        txt = (sub.text or "").strip()
        if not txt:
            continue
        if lname == "Year" and txt.isdigit():
            years.append(txt.zfill(4))
        elif lname == "Month" and txt.isdigit():
            months.append(txt.zfill(2))
        elif lname == "Day" and txt.isdigit():
            days.append(txt.zfill(2))
    if years and months and days:
        return f"{years[0]}-{months[0]}-{days[0]}"
    return None


def _extract_party_name(party_elem: Element) -> str:
    primary_parts: list[str] = []
    for alias in party_elem.iter():
        if _local_name(alias.tag) == "Alias":
            is_primary = alias.attrib.get("Primary", "true").lower() == "true"
            parts = [
                (sub.text or "").strip()
                for sub in alias.iter()
                if _local_name(sub.tag) == "NamePartValue" and (sub.text or "").strip()
            ]
            if parts:
                if is_primary:
                    return " ".join(parts)
                if not primary_parts:
                    primary_parts = parts
    if primary_parts:
        return " ".join(primary_parts)
    fallback = [
        (s.text or "").strip()
        for s in party_elem.iter()
        if _local_name(s.tag) == "NamePartValue" and (s.text or "").strip()
    ]
    return " ".join(fallback) if fallback else "UNKNOWN_SDN"


def parse_ofac_addresses(xml_bytes: bytes | str) -> list[dict[str, Any]]:
    """Extract crypto addresses from OFAC SDN_ADVANCED.XML or sdn.xml (XXE-safe)."""
    raw = xml_bytes.encode("utf-8") if isinstance(xml_bytes, str) else xml_bytes
    root: Element = DefusedET.fromstring(raw)

    feature_type_map: dict[str, tuple[str, str]] = {}
    for elem in root.iter():
        if _local_name(elem.tag) == "FeatureType":
            ft_id = elem.attrib.get("ID") or elem.attrib.get("Id") or elem.attrib.get("id")
            label = (elem.text or "").strip()
            chain = _extract_chain_from_label(label)
            if ft_id and chain:
                feature_type_map[str(ft_id)] = (chain, label)

    results: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()

    for party in root.iter():
        if _local_name(party.tag) != "DistinctParty":
            continue
        party_id = (
            party.attrib.get("FixedRef") or party.attrib.get("ID") or party.attrib.get("Id") or ""
        )
        sdn_name = _extract_party_name(party)
        for feat in party.iter():
            if _local_name(feat.tag) != "Feature":
                continue
            ft_id = feat.attrib.get("FeatureTypeID") or feat.attrib.get("FeatureTypeId") or ""
            chain_info = feature_type_map.get(str(ft_id))
            if chain_info is None:
                inline_type = feat.attrib.get("FeatureType", "")
                parsed_chain = _extract_chain_from_label(inline_type)
                if parsed_chain:
                    chain_info = (parsed_chain, inline_type)
            if chain_info is None:
                continue

            chain, feature_label = chain_info
            valid_from = _extract_date_from_element(feat)
            for sub in feat.iter():
                if _local_name(sub.tag) == "VersionDetail":
                    raw_addr = (sub.text or "").strip()
                    if not raw_addr:
                        continue
                    norm_addr = _normalize_address(raw_addr, chain)
                    if (norm_addr, chain) in seen:
                        continue
                    seen.add((norm_addr, chain))
                    results.append(
                        {
                            "address": norm_addr,
                            "chain": chain,
                            "sdn_name": sdn_name,
                            "party_id": str(party_id),
                            "feature_type": feature_label,
                            "valid_from": valid_from,
                        }
                    )

    for entry in root.iter():
        if _local_name(entry.tag) != "sdnEntry":
            continue
        uid, first_name, last_name = "", "", ""
        for child in entry:
            cname = _local_name(child.tag)
            if cname == "uid":
                uid = (child.text or "").strip()
            elif cname == "firstName":
                first_name = (child.text or "").strip()
            elif cname == "lastName":
                last_name = (child.text or "").strip()
        sdn_name = " ".join(p for p in (first_name, last_name) if p) or "UNKNOWN_SDN"
        for id_elem in entry.iter():
            if _local_name(id_elem.tag) != "id":
                continue
            id_type, id_num = "", ""
            for sub in id_elem:
                sname = _local_name(sub.tag)
                if sname == "idType":
                    id_type = (sub.text or "").strip()
                elif sname == "idNumber":
                    id_num = (sub.text or "").strip()
            chain = _extract_chain_from_label(id_type)
            if chain and id_num:
                norm_addr = _normalize_address(id_num, chain)
                if (norm_addr, chain) not in seen:
                    seen.add((norm_addr, chain))
                    results.append(
                        {
                            "address": norm_addr,
                            "chain": chain,
                            "sdn_name": sdn_name,
                            "party_id": uid,
                            "feature_type": id_type,
                            "valid_from": None,
                        }
                    )

    return results


def ingest_ofac(
    date_str: str,
    *,
    local_dir: str | None = None,
    force: bool = False,
    url: str = OFAC_SDN_ADVANCED_URL,
    session=None,
    store: BronzeStore | None = None,
    cfg: dict | None = None,
) -> dict[str, Any]:
    import requests

    c = cfg or load_config()
    d = validate_date_str(date_str)
    bronze = store or BronzeStore(c, local_dir=local_dir)
    key = bronze_key_ofac(d, bronze_prefix=bronze.bronze_prefix)

    if not force and bronze.exists(key):
        parsed = parse_ofac_addresses(bronze.get_bytes(key))
        return {"date": d, "key": key, "skipped": True, "address_count": len(parsed)}

    http = session or requests.Session()
    try:
        resp = http.get(url, timeout=180)
        resp.raise_for_status()
    except requests.RequestException as exc:
        raise OfacIngestError(f"Failed downloading OFAC from {url}: {exc}") from exc

    parsed = parse_ofac_addresses(resp.content)
    bronze.put_bytes(key, resp.content, content_type="application/xml")
    return {"date": d, "key": key, "skipped": False, "address_count": len(parsed)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingest OFAC SDN XML to Bronze")
    parser.add_argument("--date", required=True)
    parser.add_argument("--url", default=OFAC_SDN_ADVANCED_URL)
    parser.add_argument("--local-dir", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args(argv)

    res = ingest_ofac(args.date, local_dir=args.local_dir, force=args.force, url=args.url)
    log.info(f"ofac date={res['date']} addresses={res['address_count']} skipped={res['skipped']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
