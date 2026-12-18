import io
import json

import pytest

from cg_batch import labels
from cg_batch.bronze import load_pump_candidates
from cg_batch.jobs import labels as job
from cg_batch.sources import darklist, ofac
from cg_batch.sources.pump_dataset import parse_pump_csv
from cryptoguard_common.contracts import validate

# fixtures copied from test_sources.py
ADDR = "0x252a8bd2319d8a555b872990601221b3a2053bce"
SDN_XML = b"""<?xml version="1.0" standalone="yes"?>
<sdnList xmlns="https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/XML">
  <publshInformation><Publish_Date>11/20/2026</Publish_Date><Record_Count>2</Record_Count></publshInformation>
  <sdnEntry>
    <uid>1</uid><firstName>Test</firstName><lastName>PERSON</lastName><sdnType>Individual</sdnType>
    <programList><program>CYBER2</program></programList>
    <idList>
      <id><uid>10</uid><idType>Email Address</idType><idNumber>x@example.com</idNumber></id>
      <id><uid>11</uid><idType>Digital Currency Address - XBT</idType><idNumber>12aNKp2iDKuh</idNumber></id>
      <id><uid>12</uid><idType>Digital Currency Address - ETH</idType><idNumber>0x252A8bd2319d8a555b872990601221b3a2053bce</idNumber></id>
      <id><uid>13</uid><idType>Digital Currency Address - USDT</idType><idNumber>TXyz1234</idNumber></id>
    </idList>
  </sdnEntry>
  <sdnEntry>
    <uid>2</uid><lastName>TEST EXCHANGE LTD</lastName><sdnType>Entity</sdnType>
    <programList><program>CYBER2</program><program>RUSSIA-EO14024</program></programList>
    <idList>
      <id><uid>20</uid><idType>Digital Currency Address - USDT</idType><idNumber>0x252a8bd2319d8a555b872990601221b3a2053bce</idNumber></id>
    </idList>
  </sdnEntry>
</sdnList>"""

PUMP_CSV = """symbol,group,date,hour,exchange
BRD,ATW,2018-12-22,17:00,binance
brd,XYZ,2018-12-22,17:02,binance
BRD,ATW,2018-12-29,17:00,binance
DALC,ATW,2018-01-02,16:00,yobit
EVX,ATW,2019-03-10,25:00,binance
"""

CFG = {"storage": {"bronze_prefix": "bronze", "bucket": "b"}}
DARK = """[
  {"address": "0xC915eC7f4CFD1C0A8Aba090F03BfaAb588aEF9B4", "comment": "Phishing site", "date": "2020-11-14"},
  {"address": "0x09750ad360fdb7a2ee23669c4503c974d86d8694", "comment": "fake ICO", "date": ""}
]"""


def ofac_snapshot_labels():
    return labels.ofac_labels(ofac.parse_sdn_xml(io.BytesIO(SDN_XML)), confidence=1.0)


def test_ofac_labels_one_per_evm_address_and_valid_label_v1():
    out = ofac_snapshot_labels()
    assert [lbl["entity_id"] for lbl in out] == [ADDR]
    lbl = out[0]
    assert lbl["label"] == "sanctioned" and lbl["source"] == "ofac"
    assert lbl["valid_from_ts_us"] == labels.day_ts_us("2026-11-20")
    assert lbl["metadata"]["sdn_uids"] == [1, 2]
    assert lbl["metadata"]["programs"] == ["CYBER2", "RUSSIA-EO14024"]
    validate(lbl, "label.v1")
    # deterministic id
    assert lbl["label_id"] == labels.label_id(
        "ofac", "wallet", ADDR, "sanctioned", lbl["valid_from_ts_us"]
    )


def test_darklist_labels_phishing_vs_scam_and_snapshot_day_fallback():
    out = labels.darklist_labels(
        darklist.parse_darklist(DARK), confidence=0.6, snapshot_day="2026-11-30"
    )
    by_addr = {lbl["entity_id"]: lbl for lbl in out}
    phish = by_addr["0xc915ec7f4cfd1c0a8aba090f03bfaab588aef9b4"]
    assert phish["label"] == "phishing"
    assert phish["valid_from_ts_us"] == labels.day_ts_us("2020-11-14")
    scam = by_addr["0x09750ad360fdb7a2ee23669c4503c974d86d8694"]
    assert scam["label"] == "scam" and scam["valid_from_ts_us"] == labels.day_ts_us("2026-11-30")
    for lbl in out:
        validate(lbl, "label.v1")


def test_pump_labels():
    events = parse_pump_csv(PUMP_CSV).events
    out = labels.pump_labels(events, confidence=0.9)
    assert len(out) == len(events) and all(lbl["label"] == "pump" for lbl in out)
    assert {lbl["entity_type"] for lbl in out} == {"pump_event"}
    for lbl in out:
        validate(lbl, "label.v1")


def wallet(addr, day, source="ofac"):
    return labels.make_label(
        source=source,
        entity_type="wallet",
        entity_id=addr,
        label="sanctioned",
        confidence=1.0,
        valid_from_ts_us=labels.day_ts_us(day),
    )


def test_labels_from_snapshots_keeps_first_listing_and_closes_on_removal():
    a, b = "0x" + "a" * 40, "0x" + "b" * 40
    snaps = [
        ("2026-11-02", [wallet(a, "2026-11-02"), wallet(b, "2026-11-02")]),
        ("2026-11-01", [wallet(a, "2026-11-01")]),  # out of order on purpose
        ("2026-11-03", [wallet(a, "2026-11-03")]),  # b removed
        ("2026-11-04", [wallet(a, "2026-11-04"), wallet(b, "2026-11-04")]),  # b relisted
    ]
    out = labels.labels_from_snapshots(snaps, source="ofac")
    by = {(lbl["entity_id"], lbl["valid_from_ts_us"]): lbl for lbl in out}
    assert sorted(by) == sorted(
        [
            (a, labels.day_ts_us("2026-11-01")),
            (b, labels.day_ts_us("2026-11-02")),
            (b, labels.day_ts_us("2026-11-04")),
        ]
    )
    assert by[(a, labels.day_ts_us("2026-11-01"))]["valid_to_ts_us"] is None
    assert by[(b, labels.day_ts_us("2026-11-02"))]["valid_to_ts_us"] == labels.day_ts_us(
        "2026-11-03"
    )
    assert by[(b, labels.day_ts_us("2026-11-04"))]["valid_to_ts_us"] is None
    assert labels.labels_from_snapshots(list(reversed(snaps)), source="ofac") == out  # order-free
    for lbl in out:
        validate(lbl, "label.v1")


def test_reconcile_never_closes_pump_labels():
    pump = labels.pump_labels(parse_pump_csv(PUMP_CSV).events, confidence=0.9)
    inserts, closes = labels.reconcile(pump, [], sources={"pump_dataset"}, snapshot_ts_us=1)
    assert inserts == [] and closes == {}


def test_snapshot_keys_and_dated_snapshots():
    assert labels.snapshot_key(CFG, "ofac", "2026-11-30") == "bronze/ofac/sdn/2026-11-30.xml"
    assert labels.snapshot_key(CFG, "darklist", "2026-11-30") == "bronze/darklist/2026-11-30.json"
    assert (
        labels.snapshot_key(CFG, "pump_dataset", "abc123")
        == "bronze/pump_dataset/abc123/pump_telegram.csv"
    )
    assert labels.pump_snapshot_url("abc123").endswith("/abc123/pump_telegram.csv")
    assert labels.snapshot_day("2026-12-17", "2026-12-17") == "2026-12-17"  # latest scheduled run
    assert labels.snapshot_day("2026-12-10", "2026-12-17") is None  # re-run of an old interval
    keys = [
        "bronze/ofac/sdn/2026-11-30.xml",
        "bronze/ofac/sdn/2026-11-29.xml",
        "bronze/ofac/sdn/2026-12-01.xml",
        "bronze/ofac/sdn/notes.txt",
    ]
    assert labels.dated_snapshots(keys, "2026-11-30") == [
        ("2026-11-29", "bronze/ofac/sdn/2026-11-29.xml"),
        ("2026-11-30", "bronze/ofac/sdn/2026-11-30.xml"),
    ]


def test_silver_row_and_summary():
    lbl = ofac_snapshot_labels()[0]
    row = labels.silver_row(lbl)
    assert "schema_version" not in row and row["valid_to_ts_us"] is None
    assert json.loads(row["metadata_json"])["sdn_uids"] == [1, 2]
    closed = dict(row, valid_to_ts_us=5)
    assert job.summary([row, closed]) == {"labels": 2, "open": 1, "closed": 1}


def test_pump_case_rows_from_reference_csv():
    rows = labels.pump_case_rows(load_pump_candidates().values())
    assert rows and all(isinstance(r["has_trade_data"], bool) for r in rows)
    first = rows[0]
    assert first["announce_ts_us"] > 0 and first["notes"].startswith("checked_on ")
    assert set(first) == {
        "pump_id",
        "symbol",
        "exchange",
        "announce_ts_us",
        "source",
        "has_trade_data",
        "notes",
    }


class FakeS3:
    def __init__(self, objects):
        self.objects = objects

    def get_paginator(self, name):
        objects = self.objects

        class Pager:
            def paginate(self, Bucket, Prefix):  # noqa: N803 (boto3 kwargs)
                yield {"Contents": [{"Key": k} for k in sorted(objects) if k.startswith(Prefix)]}

        return Pager()

    def get_object(self, Bucket, Key):  # noqa: N803
        return {"Body": io.BytesIO(self.objects[Key][0])}

    def head_object(self, Bucket, Key):  # noqa: N803
        return {"LastModified": self.objects[Key][1]}


def test_build_labels_reads_every_bronze_snapshot():
    cfg = CFG | {"labels": {"confidence": {"ofac": 1.0, "darklist": 0.6, "pump_dataset": 0.9}}}
    s3 = FakeS3(
        {
            "bronze/ofac/sdn/2026-11-29.xml": (SDN_XML, 1),
            "bronze/ofac/sdn/2026-11-30.xml": (SDN_XML, 2),
            "bronze/darklist/2026-11-30.json": (DARK.encode(), 1),
            "bronze/pump_dataset/old/pump_telegram.csv": (b"symbol,group,date,hour,exchange\n", 1),
            "bronze/pump_dataset/new/pump_telegram.csv": (PUMP_CSV.encode(), 2),
        }
    )
    rows, stats = job.build_labels(cfg, s3, "2026-11-30")
    assert stats["ofac"] == {"labels": 1, "open": 1, "closed": 0, "snapshots": 2}
    assert stats["darklist"]["labels"] == 2
    assert stats["pump_snapshot"] == "bronze/pump_dataset/new/pump_telegram.csv"
    assert stats["pump_dataset"]["labels"] == len(parse_pump_csv(PUMP_CSV).events)
    assert len({r["label_id"] for r in rows}) == len(rows)


def test_ofac_labels_need_a_date():
    snap = ofac.parse_sdn_xml(io.BytesIO(SDN_XML.replace(b"11/20/2026", b"")))
    if snap.publish_date is None:
        with pytest.raises(ValueError):
            labels.ofac_labels(snap, confidence=1.0)
        assert labels.ofac_labels(snap, confidence=1.0, snapshot_day="2026-11-30")
