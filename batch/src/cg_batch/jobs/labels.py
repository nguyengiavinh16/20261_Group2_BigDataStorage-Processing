"""Bronze snapshots → silver.labels (Label v1) + gold.pump_cases (BAT-06).

    PYTHONPATH=batch/src python -m cg_batch.jobs.labels --date 2026-11-30
    # cluster: submitted by the labels_refresh DAG after it archived the day's snapshots

1. OFAC: every bronze/ofac/sdn/<day>.xml up to --date, oldest first → cg_batch.labels.labels_from_snapshots
   (valid_from = first snapshot listing the address, valid_to = first snapshot without it).
2. Darklist: same over bronze/darklist/<day>.json (valid_from = report date).
3. Pump dataset: the newest bronze/pump_dataset/<sha>/pump_telegram.csv → one 'pump' label per event.
4. MERGE INTO silver.labels on label_id (insert new, update valid_to/metadata); labels are small (≈ 1k rows),
   so parsing runs on the driver and Spark only writes.
5. gold.pump_cases from contracts/reference/pump_events_candidates.csv (has_trade_data = HEAD-checked on
   binance.vision in BAT-01), plus whether silver.trades already holds the pump day.
"""

import argparse
import io
import logging
import time
from datetime import date

from cg_batch import labels
from cg_batch.bronze import load_pump_candidates
from cg_batch.sources.darklist import parse_darklist
from cg_batch.sources.ofac import evm_addresses, parse_sdn_xml
from cg_batch.sources.pump_dataset import parse_pump_csv
from cg_batch.spark_io import list_keys, merge_into
from cg_batch.spark_session import get_spark
from cg_batch.storage import s3_client
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger, log_kv

log = get_logger("cg_batch.jobs.labels")

LABEL_SCHEMA = (
    "label_id string, entity_type string, entity_id string, label string, source string, "
    "confidence double, valid_from_ts_us bigint, valid_to_ts_us bigint, metadata_json string"
)
PUMP_CASE_SCHEMA = (
    "pump_id string, symbol string, exchange string, announce_ts_us bigint, source string, "
    "has_trade_data boolean, notes string"
)


def summary(rows: list[dict]) -> dict:
    return {
        "labels": len(rows),
        "open": sum(1 for r in rows if r.get("valid_to_ts_us") is None),
        "closed": sum(1 for r in rows if r.get("valid_to_ts_us") is not None),
    }


def _read(s3, bucket: str, key: str) -> bytes:
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def build_labels(cfg: dict, s3, until_day: str) -> tuple[list[dict], dict]:
    bucket, conf = cfg["storage"]["bucket"], cfg["labels"]["confidence"]
    prefix = cfg["storage"]["bronze_prefix"]
    stats, rows = {}, []

    def keys(source: str) -> list[str]:
        return list(list_keys(s3, bucket, f"{prefix}/{labels.SNAPSHOT_PREFIXES[source]}"))

    ofac_snaps = []
    for day, key in labels.dated_snapshots(keys("ofac"), until_day):
        snap = parse_sdn_xml(io.BytesIO(_read(s3, bucket, key)))
        ofac_snaps.append(
            (day, labels.ofac_labels(snap, confidence=conf["ofac"], snapshot_day=day))
        )
        stats.setdefault("ofac_evm_addresses", {})[day] = len(evm_addresses(snap))
    ofac = labels.labels_from_snapshots(ofac_snaps, source="ofac")

    dark_snaps = []
    for day, key in labels.dated_snapshots(keys("darklist"), until_day):
        parsed = parse_darklist(_read(s3, bucket, key))
        dark_snaps.append(
            (day, labels.darklist_labels(parsed, confidence=conf["darklist"], snapshot_day=day))
        )
    darklist = labels.labels_from_snapshots(dark_snaps, source="darklist")

    pump_keys = [k for k in keys("pump_dataset") if k.endswith(labels.PUMP_FILE)]
    pump = []
    if pump_keys:
        newest = max(
            pump_keys,
            key=lambda k: s3.head_object(Bucket=bucket, Key=k)["LastModified"],
        )
        parsed = parse_pump_csv(_read(s3, bucket, newest).decode("utf-8"))
        pump = labels.pump_labels(parsed.events, confidence=conf["pump_dataset"])
        stats["pump_snapshot"] = newest

    for name, part, snaps in (
        ("ofac", ofac, ofac_snaps),
        ("darklist", darklist, dark_snaps),
        ("pump_dataset", pump, [1] if pump else []),
    ):
        stats[name] = summary(part) | {"snapshots": len(snaps)}
        rows += part
    return rows, stats


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Bronze snapshots → silver.labels, gold.pump_cases"
    )
    parser.add_argument("--date", default=date.today().isoformat(), help="newest snapshot day")
    args = parser.parse_args(argv)
    until = date.fromisoformat(args.date).isoformat()

    from pyspark.sql import functions as sf

    started = time.monotonic()
    cfg = load_config()
    catalog = cfg["iceberg"]["catalog_name"]
    rows, stats = build_labels(cfg, s3_client(cfg), until)
    spark = get_spark("cg-labels", cfg)

    inserted = 0
    if rows:
        src = spark.createDataFrame([labels.silver_row(r) for r in rows], LABEL_SCHEMA)
        sources = sorted({r["source"] for r in rows})
        on = (
            "t.label_id = s.label_id AND t.source IN (" + ", ".join(f"'{s}'" for s in sources) + ")"
        )
        inserted = merge_into(
            spark,
            f"{catalog}.silver.labels",
            src,
            on,
            when_matched="WHEN MATCHED THEN UPDATE SET *",
        )

    cases = labels.pump_case_rows(load_pump_candidates().values())
    in_silver = {
        r["symbol"]
        for r in spark.table(f"{catalog}.silver.trades").select("symbol").distinct().collect()
    }
    for c in cases:
        c["notes"] += "; in silver.trades" if c["symbol"] in in_silver else ""
    merge_into(
        spark,
        f"{catalog}.gold.pump_cases",
        spark.createDataFrame(cases, PUMP_CASE_SCHEMA),
        "t.pump_id = s.pump_id",
        when_matched="WHEN MATCHED THEN UPDATE SET *",
    )
    usable = (
        spark.table(f"{catalog}.gold.pump_cases")
        .where(sf.col("has_trade_data"))
        .where(sf.col("exchange") == "binance")
        .count()
    )
    log_kv(
        log,
        logging.INFO,
        "labels merged",
        job="labels",
        date=until,
        rows_in=len(rows),
        rows_out=inserted,
        rows_rejected=0,
        pump_cases=len(cases),
        pump_cases_with_trade_data=usable,
        duration_s=round(time.monotonic() - started, 1),
        **stats,
    )
    spark.stop()


if __name__ == "__main__":
    main()
