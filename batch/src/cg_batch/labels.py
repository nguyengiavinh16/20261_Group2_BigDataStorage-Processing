"""Unified, time-bounded labels (BAT-06): OFAC, darklist, pump dataset → silver.labels (Label v1) + gold.pump_cases.

Time validity (R4 §7: at evaluation time T only labels with valid_from ≤ T < valid_to may be used):
- ofac: SDN.XML has no listing date (docs/source-notes.md §3), so valid_from = the publish date of the first
  archived snapshot that contains the address; valid_to = publish date of the first snapshot without it.
- darklist: valid_from = report date (snapshot date if missing); same closing rule on removal.
- pump_dataset: valid_from = announce time; never closed.
reconcile() keeps an address's open label across snapshots instead of re-creating it every day.
"""

import hashlib
import json
from collections.abc import Iterable, Mapping
from datetime import date, datetime, timezone

from cg_batch.sources.darklist import DarklistParse
from cg_batch.sources.ofac import SdnSnapshot, evm_addresses
from cg_batch.sources.pump_dataset import PumpEvent
from cryptoguard_common.timeutil import US_PER_SECOND

SCHEMA_VERSION = "1.0"


def day_ts_us(day: date | str) -> int:
    d = date.fromisoformat(day) if isinstance(day, str) else day
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp()) * US_PER_SECOND


def label_id(
    source: str, entity_type: str, entity_id: str, label: str, valid_from_ts_us: int
) -> str:
    """Deterministic id of label.v1: sha1('<source>|<entity_type>|<entity_id>|<label>|<valid_from_ts_us>')."""
    key = f"{source}|{entity_type}|{entity_id}|{label}|{valid_from_ts_us}"
    return hashlib.sha1(key.encode("utf-8")).hexdigest()


def make_label(
    *,
    source: str,
    entity_type: str,
    entity_id: str,
    label: str,
    confidence: float,
    valid_from_ts_us: int,
    metadata: dict | None = None,
) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "label_id": label_id(source, entity_type, entity_id, label, valid_from_ts_us),
        "entity_type": entity_type,
        "entity_id": entity_id,
        "label": label,
        "source": source,
        "confidence": confidence,
        "valid_from_ts_us": valid_from_ts_us,
        "valid_to_ts_us": None,
        "metadata": metadata or {},
    }


def ofac_labels(
    snapshot: SdnSnapshot, *, confidence: float, snapshot_day: str | None = None
) -> list[dict]:
    """One 'sanctioned' label per EVM address listed in the snapshot (all SDN entries in metadata)."""
    day = snapshot.publish_date or snapshot_day
    if day is None:
        raise ValueError("OFAC snapshot without Publish_Date: pass snapshot_day")
    ts = day_ts_us(day)
    out = []
    for address, entries in sorted(evm_addresses(snapshot).items()):
        meta = {
            "sdn_uids": sorted({e.sdn_uid for e in entries}),
            "names": sorted({e.name for e in entries}),
            "programs": sorted({p for e in entries for p in e.programs}),
            "currency_tags": sorted({e.currency for e in entries}),
            "publish_date": day,
        }
        out.append(
            make_label(
                source="ofac",
                entity_type="wallet",
                entity_id=address,
                label="sanctioned",
                confidence=confidence,
                valid_from_ts_us=ts,
                metadata=meta,
            )
        )
    return out


def darklist_label(comment: str) -> str:
    return "phishing" if "phish" in comment.lower() else "scam"


def darklist_labels(parsed: DarklistParse, *, confidence: float, snapshot_day: str) -> list[dict]:
    return [
        make_label(
            source="darklist",
            entity_type="wallet",
            entity_id=e.address,
            label=darklist_label(e.comment),
            confidence=confidence,
            valid_from_ts_us=day_ts_us(e.reported_date or snapshot_day),
            metadata={"comment": e.comment, "reported_date": e.reported_date},
        )
        for e in parsed.entries
    ]


def pump_labels(events: Iterable[PumpEvent], *, confidence: float) -> list[dict]:
    return [
        make_label(
            source="pump_dataset",
            entity_type="pump_event",
            entity_id=e.pump_id,
            label="pump",
            confidence=confidence,
            valid_from_ts_us=e.announce_ts_us,
            metadata={
                "coin": e.coin,
                "exchange": e.exchange,
                "groups": list(e.groups),
                "rows": e.rows,
            },
        )
        for e in events
    ]


def _identity(label: Mapping) -> tuple[str, str, str, str]:
    return (label["source"], label["entity_type"], label["entity_id"], label["label"])


def reconcile(
    open_labels: Iterable[Mapping],
    current: Iterable[Mapping],
    *,
    sources: set[str],
    snapshot_ts_us: int,
    closable: set[str] = frozenset({"ofac", "darklist"}),
) -> tuple[list[dict], dict[str, int]]:
    """(labels to insert, {label_id: valid_to_ts_us} to close) for the `sources` refreshed in this run.

    An identity (source, entity_type, entity_id, label) already open stays as is (keeps its valid_from).
    An open label of a refreshed, closable source that is missing from `current` is closed at snapshot time.
    """
    open_by_id = {_identity(lbl): lbl for lbl in open_labels if lbl["source"] in sources}
    current_ids = {_identity(lbl) for lbl in current}
    inserts = [dict(lbl) for lbl in current if _identity(lbl) not in open_by_id]
    closes = {
        lbl["label_id"]: snapshot_ts_us
        for ident, lbl in open_by_id.items()
        if ident not in current_ids and lbl["source"] in closable
    }
    return inserts, closes


def silver_row(label: Mapping) -> dict:
    """Label v1 → silver.labels columns (metadata as JSON text, no schema_version)."""
    return {
        "label_id": label["label_id"],
        "entity_type": label["entity_type"],
        "entity_id": label["entity_id"],
        "label": label["label"],
        "source": label["source"],
        "confidence": float(label["confidence"]),
        "valid_from_ts_us": label["valid_from_ts_us"],
        "valid_to_ts_us": label.get("valid_to_ts_us"),
        "metadata_json": json.dumps(
            label.get("metadata") or {}, ensure_ascii=False, sort_keys=True
        ),
    }


def pump_case_rows(candidates: Iterable[Mapping]) -> list[dict]:
    """gold.pump_cases from contracts/reference/pump_events_candidates.csv (HEAD-checked on binance.vision)."""
    rows = []
    for c in candidates:
        notes = [
            f"checked_on {c['checked_on']}",
            f"baseline days {c['prior_days_available']}/{c['baseline_days']}",
        ]
        if c.get("notes"):
            notes.append(c["notes"])
        rows.append(
            {
                "pump_id": c["pump_id"],
                "symbol": c["symbol"],
                "exchange": c["exchange"],
                "announce_ts_us": int(c["announce_ts_us"]),
                "source": c.get("source") or "pump_dataset",
                "has_trade_data": str(c["has_trade_data"]).lower() == "true",
                "notes": "; ".join(notes),
            }
        )
    return rows


def labels_from_snapshots(
    snapshots: Iterable[tuple[str, list[dict]]], *, source: str
) -> list[dict]:
    """Every label of `source` over its snapshot history (oldest first), with valid_to where it was dropped.

    A full rebuild from Bronze instead of an incremental update: re-running gives the same rows whatever
    order the snapshots were archived in, and silver.labels is MERGEd on label_id from the result.
    """
    open_: dict[str, dict] = {}
    all_: dict[str, dict] = {}
    for day, current in sorted(snapshots, key=lambda s: s[0]):
        inserts, closes = reconcile(
            open_.values(), current, sources={source}, snapshot_ts_us=day_ts_us(day)
        )
        for lbl in inserts:
            all_[lbl["label_id"]] = open_[lbl["label_id"]] = lbl
        for lid, ts in closes.items():
            all_[lid] = all_[lid] | {"valid_to_ts_us": ts}
            open_.pop(lid)
    return sorted(all_.values(), key=lambda lbl: lbl["label_id"])


# Bronze snapshots (batch/airflow/dags/README.md): one object per day (OFAC, darklist) or per git commit (pump)
SNAPSHOT_PREFIXES = {"ofac": "ofac/sdn/", "darklist": "darklist/", "pump_dataset": "pump_dataset/"}
PUMP_REPO = "SystemsLab-Sapienza/pump-and-dump-dataset"
PUMP_FILE = "pump_telegram.csv"


def snapshot_key(cfg: dict, source: str, day_or_sha: str) -> str:
    prefix = f"{cfg['storage']['bronze_prefix']}/{SNAPSHOT_PREFIXES[source]}"
    name = {"ofac": f"{day_or_sha}.xml", "darklist": f"{day_or_sha}.json"}.get(source)
    return prefix + (name or f"{day_or_sha}/{PUMP_FILE}")


def snapshot_day(interval_end_day: str, today: str) -> str | None:
    """Day to file today's OFAC/darklist download under: today, or None when an old interval is re-run.

    Both URLs only serve the current list, so storing it under an older day would date today's labels in the
    past and leak them into earlier days.
    """
    return today if interval_end_day >= today else None


def pump_snapshot_url(sha: str) -> str:
    return f"https://raw.githubusercontent.com/{PUMP_REPO}/{sha}/{PUMP_FILE}"


def dated_snapshots(keys: Iterable[str], until_day: str) -> list[tuple[str, str]]:
    """(day, key) of daily snapshot keys '…/<YYYY-MM-DD>.<ext>' dated ≤ until_day, oldest first."""
    out = []
    for key in keys:
        stem = key.rsplit("/", 1)[-1].split(".", 1)[0]
        try:
            day = date.fromisoformat(stem).isoformat()
        except ValueError:
            continue
        if day <= until_day:
            out.append((day, key))
    return sorted(out)
