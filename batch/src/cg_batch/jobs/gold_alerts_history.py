"""Bronze archived alerts.v1 / replay.alerts.v1 -> cg.gold.alerts_history."""

from __future__ import annotations

import argparse
import gzip
import json
import time
from typing import Any

from cg_batch.bronze_store import BronzeStore, validate_date_str
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import is_valid
from cryptoguard_common.log import get_logger, log_kv

log = get_logger("cg_batch.jobs.gold_alerts_history")


def parse_archived_alerts(content: bytes) -> tuple[list[dict[str, Any]], int]:
    """Parse .jsonl or .jsonl.gz archive of Alert v1 records into cg.gold.alerts_history rows."""
    if content[:2] == b"\x1f\x8b":
        content = gzip.decompress(content)
    rows: list[dict[str, Any]] = []
    rejected = 0
    for line in content.decode("utf-8", errors="replace").splitlines():
        text = line.strip()
        if not text:
            continue
        try:
            obj = json.loads(text)
        except json.JSONDecodeError:
            rejected += 1
            continue
        if not isinstance(obj, dict) or not is_valid(obj, "alert.v1"):
            rejected += 1
            continue
        rows.append(
            {
                "alert_id": obj["alert_id"],
                "case_id": obj["case_id"],
                "alert_type": obj["alert_type"],
                "symbol": obj["symbol"],
                "exchange": obj["exchange"],
                "window_start_ts_us": int(obj["window_start_ts_us"]),
                "window_end_ts_us": int(obj["window_end_ts_us"]),
                "detected_at_ts_us": int(obj["detected_at_ts_us"]),
                "risk_score": float(obj["risk_score"]),
                "severity": obj["severity"],
                "reasons_json": json.dumps(obj["reasons"], separators=(",", ":")),
                "rule_version": obj["rule_version"],
                "model_version": obj.get("model_version"),
                "replay_run_id": obj.get("replay_run_id"),
            }
        )
    return rows, rejected


def run_gold_alerts_history(
    date_str: str,
    *,
    local_dir: str | None = None,
    cfg: dict | None = None,
) -> dict[str, Any]:
    from pyspark.sql import functions as F  # noqa: N812
    from pyspark.sql.window import Window

    t0 = time.monotonic()
    c = cfg or load_config()
    d = validate_date_str(date_str)
    store = BronzeStore(c, local_dir=local_dir)
    spark = get_spark(f"cg-gold-alerts-history-{d}", c)

    all_rows: list[dict[str, Any]] = []
    rejected = 0
    for topic_name in ("alerts.v1", "replay.alerts.v1"):
        prefix = f"{store.bronze_prefix}/kafka/{topic_name}/dt={d}/"
        for key in store.list_keys(prefix):
            if key.endswith(".jsonl") or key.endswith(".jsonl.gz"):
                rows, rej = parse_archived_alerts(store.get_bytes(key))
                all_rows.extend(rows)
                rejected += rej

    if all_rows:
        df = spark.createDataFrame(all_rows).withColumn(
            "detected_at", F.timestamp_micros(F.col("detected_at_ts_us"))
        )
        win = Window.partitionBy("alert_id").orderBy(F.col("detected_at_ts_us").desc())
        dedup_df = df.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")
        rows_out = int(dedup_df.count())
        dedup_df.createOrReplaceTempView("_stg_gold_alerts_history")
        spark.sql(
            """
            MERGE INTO cg.gold.alerts_history AS t
            USING _stg_gold_alerts_history AS s
            ON t.alert_id = s.alert_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    else:
        rows_out = 0

    summary = {
        "job": "gold_alerts_history",
        "date": d,
        "rows_in": len(all_rows) + rejected,
        "rows_out": rows_out,
        "rows_rejected": rejected,
        "duration_s": round(time.monotonic() - t0, 3),
    }
    log_kv(log, 20, "gold_alerts_history complete", **summary)
    return summary


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Archive alerts.v1 -> cg.gold.alerts_history")
    parser.add_argument("--date", required=True, help="UTC date YYYY-MM-DD")
    parser.add_argument("--local-dir", default=None)
    args = parser.parse_args(argv)
    run_gold_alerts_history(args.date, local_dir=args.local_dir)


if __name__ == "__main__":
    main()
