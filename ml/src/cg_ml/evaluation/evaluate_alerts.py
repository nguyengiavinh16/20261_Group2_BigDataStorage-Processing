"""O6 Evaluation runner comparing Rule-based vs Isolation Forest vs XGBoost vs Hybrid."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from cg_ml.evaluation.metrics import PumpEvent, evaluate, precision_at_k
from cg_ml.training.datasets import time_based_split
from cg_ml.training.synthetic import FEATURES, generate_synthetic_dataset
from cg_ml.training.train_isolation_forest import train_isolation_forest_pipeline
from cg_ml.training.train_xgboost import train_xgboost_pipeline
from cryptoguard_common.config import load_config
from cryptoguard_common.paths import repo_root
from cryptoguard_common.timeutil import iso_to_us, now_us, us_to_iso
from detector.rules import evaluate_pump


def _eval_dict(name: str, alerts: list[dict[str, Any]], events: list[PumpEvent], days: float) -> dict[str, Any]:
    res = evaluate(alerts, events, days_covered=days)
    return {
        "detector": name,
        "n_events": res.n_events,
        "n_alerts": res.n_alerts,
        "detected_events": res.detected_events,
        "recall": round(res.recall, 4),
        "precision": round(res.precision, 4),
        "precision_at_10": round(precision_at_k(alerts, events, k=10), 4),
        "false_alerts_per_day": round(res.false_alerts_per_day, 4),
        "median_delay_s": res.median_delay_s,
    }


def run_demo_evaluation(
    *,
    n_samples: int = 1500,
    seed: int = 42,
    output_dir: str | Path | None = None,
) -> dict[str, Any]:
    cfg = load_config("local", env={})
    pump_rule = cfg["detector"]["pump_rule"]
    df = generate_synthetic_dataset(n_samples=n_samples, pump_ratio=0.05, seed=seed)
    test_df = time_based_split(df).test_df.copy()

    if_res = train_isolation_forest_pipeline(synthetic_rows=n_samples, seed=seed, no_mlflow=True)
    xgb_res = train_xgboost_pipeline(synthetic_rows=n_samples, seed=seed, no_mlflow=True)
    if_probs = if_res["model"].predict(None, test_df[FEATURES])
    xgb_probs = xgb_res["model"].predict(None, test_df[FEATURES])
    if_thr = float(if_res["metadata"]["threshold"])
    xgb_thr = float(xgb_res["metadata"]["threshold"])

    events: list[PumpEvent] = []
    alerts_rule: list[dict[str, Any]] = []
    alerts_if: list[dict[str, Any]] = []
    alerts_xgb: list[dict[str, Any]] = []
    alerts_hybrid: list[dict[str, Any]] = []

    for idx, (_, row) in enumerate(test_df.iterrows()):
        ws_us = iso_to_us(str(row["window_start"]))
        we_us = iso_to_us(str(row["window_end"]))
        sym = str(row["symbol"]).upper()
        ex = str(row["exchange"]).lower()
        if int(row["label"]) == 1:
            events.append(PumpEvent(f"gt-{idx}", sym, ex, ws_us))

        feat = {
            "symbol": sym,
            "exchange": ex,
            "window_start_ts_us": ws_us,
            "window_end_ts_us": we_us,
            "trade_count": int(row["trade_count"]),
            "price_change_pct": float(row["price_change_pct"]),
            "taker_buy_ratio": float(row["taker_buy_ratio"]),
            "volume_z": float(row["volume_z"]),
        }
        r_hit = evaluate_pump(feat, pump_rule)
        if r_hit is not None:
            alerts_rule.append({**feat, "alert_type": "PUMP_SUSPECTED", "risk_score": r_hit.risk_score})
        if float(if_probs[idx]) >= if_thr:
            alerts_if.append({**feat, "alert_type": "PUMP_SUSPECTED", "risk_score": float(if_probs[idx])})
        if float(xgb_probs[idx]) >= xgb_thr:
            alerts_xgb.append({**feat, "alert_type": "PUMP_SUSPECTED", "risk_score": float(xgb_probs[idx])})
        if r_hit is not None or float(xgb_probs[idx]) >= max(xgb_thr, 0.85):
            score = max(r_hit.risk_score if r_hit else 0.0, float(xgb_probs[idx]))
            alerts_hybrid.append({**feat, "alert_type": "PUMP_SUSPECTED", "risk_score": score})

    days = max(1 / 24, len(test_df) / 1440.0)
    report = {
        "generated_at": us_to_iso(now_us()),
        "detectors": [
            _eval_dict("rule_based", alerts_rule, events, days),
            _eval_dict("isolation_forest", alerts_if, events, days),
            _eval_dict("xgboost", alerts_xgb, events, days),
            _eval_dict("hybrid_rule_xgb", alerts_hybrid, events, days),
        ],
    }

    out_dir = Path(output_dir) if output_dir else (repo_root() / "reports")
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "evaluation_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    lines = [
        "# CryptoGuard Evaluation Report (O6)",
        "",
        "| Detector | Events | Detected | Recall | Precision | P@10 | False/Day | Median Delay (s) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for d in report["detectors"]:
        lines.append(
            f"| {d['detector']} | {d['n_events']} | {d['detected_events']} | {d['recall']:.4f} | "
            f"{d['precision']:.4f} | {d['precision_at_10']:.4f} | {d['false_alerts_per_day']:.2f} | {d['median_delay_s']} |"
        )
    (out_dir / "evaluation_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return report


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--demo", action="store_true")
    parser.add_argument("--rows", type=int, default=1500)
    parser.add_argument("--out-dir", default=None)
    args = parser.parse_args()
    run_demo_evaluation(n_samples=args.rows, output_dir=args.out_dir)


if __name__ == "__main__":
    main()
