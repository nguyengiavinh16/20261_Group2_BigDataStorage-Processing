"""Reproducible R5 diagnostic on an existing R4 export; never downloads data.

This evaluates precomputed Gold features, not the Kafka/Flink replay. BTC-quoted
features are accepted only when the export actually has converted USD volume.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from collections import Counter
from datetime import date
from pathlib import Path

import pandas as pd
import yaml

from cg_ml.evaluation.events import EventSet, Rejected, pick_control_days
from cg_ml.evaluation.report import build_report, render_markdown
from cg_ml.evaluation.run import log_to_mlflow
from cg_ml.training import dataset as ds
from cg_ml.training.train import load_event_set
from cg_serving.load_parquet import feature_docs, quality_docs, wallet_docs
from cg_serving.queries import to_api
from cg_serving.settings import settings
from cg_serving.sink import MongoSinkProcessor
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic_registry, validate
from cryptoguard_common.timeutil import US_PER_SECOND, us_to_iso
from detector.baseline import ScoredFeature
from detector.cases import advance_case, build_alert


def configuration() -> dict:
    defaults = yaml.safe_load(
        (Path(__file__).resolve().parents[3] / "config/evaluation.yaml").read_text()
    )
    return {**defaults, **load_config().get("evaluation", {})}


def rule_versions(cfg: dict, options: dict) -> dict[str, dict]:
    result = {cfg["detector"]["pump_rule"]["version"]: cfg["detector"]}
    for name, overrides in options["rule_candidates"].items():
        # All candidates pass through the shared config loader and preserve profile overrides.
        env = {
            **os.environ,
            **{
                f"CG_DETECTOR__PUMP_RULE__{k.upper()}": str(v)
                for k, v in {**overrides, "version": name}.items()
            },
        }
        result[name] = load_config(env=env)["detector"]
    return result


def gold_alerts(records: list[dict], detector: dict) -> list[dict]:
    """Call R3's case/rule functions over already computed features, without changing them."""
    states, alerts = {}, []
    for record in sorted(
        records, key=lambda r: (r["window_start_ts_us"], r["symbol"], r["exchange"])
    ):
        key = record["symbol"], record["exchange"]
        scored = ScoredFeature(
            record, "gold" if record.get("volume_z") is not None else None, "export"
        )
        states[key], hit = advance_case(
            states.get(key),
            scored,
            detector["pump_rule"],
            detector["dump_rule"],
            gap_us=detector["case_merge_minutes"] * 60 * US_PER_SECOND,
        )
        if hit:
            # Diagnostic detected time = event window end, so the report is independent of speed.
            alert = build_alert(
                hit, record, states[key].case.case_id, detected_at_ts_us=record["window_end_ts_us"]
            )
            validate(alert, "alert.v1")
            alerts.append(alert)
    return alerts


def assess(features: pd.DataFrame, events_path: Path, cfg: dict, options: dict, run_id: str):
    rows = ds.prepare(features, "binance")
    candidates = load_event_set(events_path, usd_symbols=ds.usd_symbols(rows))
    usable = ds.usable_events(rows, candidates.events)
    ids = {e.event_id for e in usable}
    event_set = EventSet(
        usable,
        candidates.rejected
        + [
            Rejected(e.event_id, "no_feature_rows_in_attached_export")
            for e in candidates.events
            if e.event_id not in ids
        ],
    )
    if not usable:
        raise ValueError("attached export has no event with feature coverage")
    from datetime import datetime, timezone

    docs = [
        to_api(d) | {"replay_run_id": run_id}
        for d in feature_docs(rows, datetime.now(timezone.utc))
    ]
    versions = rule_versions(cfg, options)
    alerts = [alert for detector in versions.values() for alert in gold_alerts(docs, detector)]
    symbol_days = sorted({(r["symbol"], us_to_iso(r["window_start_ts_us"])[:10]) for r in docs})
    report = build_report(
        alerts,
        event_set,
        days_covered=len(symbol_days),
        run_id=run_id,
        expected_versions=list(versions),
        before_minutes=options["before_minutes"],
        after_minutes=options["after_minutes"],
    )
    controls = []
    control_warnings = []
    for event in usable:
        event_days = [
            date.fromisoformat(us_to_iso(e.start_ts_us)[:10])
            for e in usable
            if e.symbol == event.symbol
        ]
        available = [date.fromisoformat(d) for s, d in symbol_days if s == event.symbol]
        try:
            chosen = pick_control_days(available, event_days, options["control_days_per_event"])
        except ValueError as exc:
            chosen = []
            control_warnings.append(f"{event.symbol}: chưa đủ ngày đối chứng ({exc})")
        controls.extend({"symbol": event.symbol, "date": d.isoformat()} for d in chosen)
    report.update(
        scope="offline_gold_diagnostic",
        rule_parameters={name: det["pump_rule"] for name, det in versions.items()},
        coverage={
            "rows": len(rows),
            "symbol_days": symbol_days,
            "control_days": controls,
            "null_volume_z": int(rows.volume_z.isna().sum()),
            "event_days": len({e.start_ts_us // ds.DAY_US for e in usable}),
        },
        model={
            "status": "blocked_insufficient_event_days"
            if len({e.start_ts_us // ds.DAY_US for e in usable}) < 3
            else "not_run",
            "required_event_days": 3,
        },
    )
    report["warnings"] += control_warnings + [
        "Gold diagnostic: không phải kết quả Kafka/Flink replay MLS-06.",
        "Gold đã quy đổi USD cho GTO-BTC; không dùng kết quả này để kết luận về replay strict USD.",
        "pump-v2-candidate chưa được R3 duyệt; không phải rule v2 đã triển khai.",
        "Ngày-symbol là ngày có dữ liệu quan sát, không đảm bảo đủ 24 giờ; không suy rộng alert sai/ngày.",
        "Model chưa được huấn luyện trong chẩn đoán này; xem readiness trước khi chạy MLS-08.",
    ]
    return report, docs, alerts


def populate(db, gold_dir: Path, run_id: str, docs: list[dict], alerts: list[dict]) -> dict:
    """Exercise the same validation/mapping as the Kafka sink; replay stays isolated."""
    sink = MongoSinkProcessor(db, mode="replay")
    registry = topic_registry()["topics"]
    names = {t["schema"]: t["name"] for t in registry if t["name"].startswith("replay.")}
    results = Counter()
    for schema, records in (("symbol_features_1m", docs), ("alert", alerts)):
        for record in records:
            results[
                sink.process_message(
                    names[f"{schema}.v1.schema.json"], json.dumps(record, allow_nan=False)
                )
            ] += 1
    for record in wallet_docs(
        pd.read_parquet(gold_dir / "wallet_risk.parquet"), settings()["min_wallet_risk"]
    ):
        db["wallet_risk"].replace_one({"_id": record["_id"]}, record, upsert=True)
    for record in quality_docs(pd.read_parquet(gold_dir / "data_quality_daily.parquet")):
        db["data_quality_daily"].replace_one({"_id": record["_id"]}, record, upsert=True)
    return {"run_id": run_id, **results}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--out-dir", type=Path, default=Path("ml/reports/attached-data"))
    parser.add_argument("--run-id", default="r5-attached-gold-v1")
    parser.add_argument(
        "--mongo", action="store_true", help="also populate the configured Mongo replay collections"
    )
    parser.add_argument("--mlflow", action="store_true", help="log to configured MLflow URI")
    args = parser.parse_args(argv)
    cfg = load_config()
    gold = args.data_dir / "gold"
    report, docs, alerts = assess(
        pd.read_parquet(gold / "symbol_features_1m.parquet"),
        gold / "pump_cases.parquet",
        cfg,
        configuration(),
        args.run_id,
    )
    report["input_sha256"] = {
        name: hashlib.sha256((gold / name).read_bytes()).hexdigest()
        for name in ("symbol_features_1m.parquet", "pump_cases.parquet")
    }
    if args.mongo:
        from pymongo import MongoClient

        with MongoClient(cfg["mongo"]["uri"], serverSelectionTimeoutMS=3000) as client:
            report["sink"] = populate(client[cfg["mongo"]["db"]], gold, args.run_id, docs, alerts)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    md_path, json_path = args.out_dir / "O6.md", args.out_dir / "O6.json"
    md_path.write_text(render_markdown(report), encoding="utf-8")
    json_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    (args.out_dir / "replay_alerts.jsonl").write_text(
        "".join(json.dumps(a, allow_nan=False) + "\n" for a in alerts)
    )
    if args.mlflow:
        log_to_mlflow(report, md_path, json_path)
    print(
        json.dumps(
            {
                "run_id": args.run_id,
                "events": len(report["events_used"]),
                "versions": report["versions"],
                "report": str(md_path),
            },
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
