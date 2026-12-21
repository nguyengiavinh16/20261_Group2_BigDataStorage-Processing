"""Build and render the evaluation report O6 (MLS-06). Pure functions: no I/O, no Mongo, no MLflow.

Input: alerts of ONE replay run (replay_run_id must be set on every alert), the ground-truth event
set from events.py, and the match parameters. Output: a JSON-serialisable dict and Markdown text.
Metric definitions live in metrics.py; this module only groups, aggregates and formats them.
"""

from __future__ import annotations

import math
from collections import defaultdict
from datetime import datetime, timezone

from cg_ml.evaluation.events import EventSet
from cg_ml.evaluation.metrics import PUMP_TYPES, evaluate, precision_at_k

MIN_EVENTS_FOR_CONCLUSION = 5
K_TOP = 10


class ReplayRunError(ValueError):
    """Alerts are not from exactly one replay run (live alerts or mixed runs are refused)."""


def wilson_ci(successes: int, n: int, z: float = 1.96) -> tuple[float | None, float | None]:
    """95% Wilson score interval for a proportion (recall over n events). Small n gives wide bounds."""
    if n <= 0:
        return None, None
    p = successes / n
    denom = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / denom
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / denom
    return max(0.0, centre - half), min(1.0, centre + half)


def check_single_replay_run(alerts: list[dict]) -> str | None:
    """Return the one replay_run_id, or None when there are no alerts. Raises on live or mixed."""
    if not alerts:
        return None
    missing = [
        a.get("alert_id", "?")
        for a in alerts
        if not isinstance(a.get("replay_run_id"), str) or not a["replay_run_id"].strip()
    ]
    if missing:
        raise ReplayRunError(f"{len(missing)} live alerts given to evaluation (e.g. {missing[0]})")
    run_ids = {a["replay_run_id"] for a in alerts}
    if len(run_ids) != 1:
        raise ReplayRunError(f"alerts from several replay runs: {sorted(run_ids)}")
    return run_ids.pop()


def version_label(alert: dict) -> str:
    model = alert.get("model_version")
    return f"{alert['rule_version']} + {model}" if model else alert["rule_version"]


def build_report(
    alerts: list[dict],
    event_set: EventSet,
    *,
    days_covered: float,
    before_minutes: int = 10,
    after_minutes: int = 30,
    generated_at: datetime | None = None,
    run_id: str | None = None,
    expected_versions: list[str] | None = None,
) -> dict:
    if not math.isfinite(days_covered) or days_covered <= 0:
        raise ValueError(
            "days_covered must be > 0 (number of symbol-days replayed, see README §1.2)"
        )
    events = event_set.events
    if not events:
        raise ValueError("no usable pump events: check the candidates CSV and BAT-01 criteria")
    observed_run = check_single_replay_run(alerts)
    if run_id and observed_run and run_id != observed_run:
        raise ReplayRunError("requested run_id does not match alert run")
    run_id = run_id or observed_run
    if before_minutes < 0 or after_minutes < 0:
        raise ValueError("match windows must be nonnegative")

    groups: dict[str, list[dict]] = defaultdict(list)
    for version in expected_versions or []:
        groups[version] = []
    for alert in alerts:
        groups[version_label(alert)].append(alert)

    versions: dict[str, dict] = {}
    for label in sorted(groups):
        rows = groups[label]
        res = evaluate(
            rows,
            events,
            days_covered=days_covered,
            before_minutes=before_minutes,
            after_minutes=after_minutes,
        )
        lo, hi = wilson_ci(res.detected_events, res.n_events)
        versions[label] = {
            "n_alerts_pump": res.n_alerts,
            "detected_events": res.detected_events,
            "recall": res.recall,
            "recall_ci95": [lo, hi],
            "precision": res.precision,
            "precision_at_10": precision_at_k(
                rows, events, K_TOP, before_minutes=before_minutes, after_minutes=after_minutes
            ),
            "median_delay_s": res.median_delay_s,
            "false_alerts_per_day": res.false_alerts_per_day,
            "events": [
                {
                    "event_id": ev.event_id,
                    "symbol": ev.symbol,
                    "detected": ev.event_id in res.delays_s,
                    "delay_s": res.delays_s.get(ev.event_id),
                }
                for ev in events
            ],
        }

    warnings: list[str] = []
    if len(events) < MIN_EVENTS_FOR_CONCLUSION:
        warnings.append(
            f"chỉ {len(events)} vụ dùng được (< {MIN_EVENTS_FOR_CONCLUSION}): "
            "không đủ để kết luận, xem khoảng tin cậy"
        )
    if not alerts:
        warnings.append("replay run không có alert pump nào: kiểm tra replay và detector")

    ts = generated_at or datetime.now(timezone.utc)
    return {
        "run_id": run_id,
        "generated_at": ts.isoformat(timespec="seconds"),
        "params": {
            "before_minutes": before_minutes,
            "after_minutes": after_minutes,
            "days_covered": days_covered,
            "pump_types": sorted(PUMP_TYPES),
            "k_top": K_TOP,
        },
        "events_used": [
            {
                "event_id": e.event_id,
                "symbol": e.symbol,
                "exchange": e.exchange,
                "start_ts_us": e.start_ts_us,
            }
            for e in events
        ],
        "events_rejected": [
            {"event_id": r.event_id, "reason": r.reason} for r in event_set.rejected
        ],
        "versions": versions,
        "warnings": warnings,
    }


def _pct(x: float | None) -> str:
    return "—" if x is None else f"{x * 100:.1f}%"


def _num(x: float | None, digits: int = 1) -> str:
    return "—" if x is None else f"{x:.{digits}f}"


def render_markdown(report: dict) -> str:
    p = report["params"]
    lines = [
        f"# Báo cáo đánh giá (O6) · replay run `{report['run_id'] or 'n/a'}`",
        "",
        f"Tạo lúc: {report['generated_at']}",
        f"Phạm vi: `{report.get('scope', 'strict_usd_replay')}`",
        "",
        "## Tham số match",
        "",
        f"- Cửa sổ: {p['before_minutes']} phút trước đến {p['after_minutes']} phút sau thời điểm thông báo",
        f"- Loại alert tính là phát hiện: {', '.join(p['pump_types'])}",
        f"- Ngày-symbol đã replay (mẫu số của alert sai/ngày): {p['days_covered']}",
        f"- Số vụ dùng: {len(report['events_used'])}; bị loại: {len(report['events_rejected'])}",
        "",
    ]
    if p.get("usd_policy"):
        lines += [
            f"- Chính sách USD: `{p['usd_policy']}`; tỷ giá: `{p['rate_symbol']}`",
            f"- Sàn chấm metric: `{p['evaluation_exchange']}`; bỏ bản tổng hợp `ALL`",
            "",
        ]
    if report["warnings"]:
        lines += ["## Cảnh báo", ""] + [f"- ⚠ {w}" for w in report["warnings"]] + [""]

    lines += [
        "## So sánh theo rule / model version",
        "",
        "| Version | Alert pump | Recall (95% CI) | Precision | Precision@10 | Độ trễ trung vị (s) | Alert sai/ngày |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for label, v in report["versions"].items():
        lo, hi = v["recall_ci95"]
        ci = "—" if lo is None else f"{_pct(v['recall'])} [{_pct(lo)}, {_pct(hi)}]"
        lines.append(
            f"| `{label}` | {v['n_alerts_pump']} | {ci} | {_pct(v['precision'])} | "
            f"{_pct(v['precision_at_10'])} | {_num(v['median_delay_s'])} | "
            f"{_num(v['false_alerts_per_day'], 2)} |"
        )
    lines.append("")

    for label, v in report["versions"].items():
        lines += [
            f"### Chi tiết theo vụ · `{label}`",
            "",
            "| Vụ | Symbol | Phát hiện | Độ trễ (s) |",
            "|---|---|:---:|---:|",
        ]
        for ev in v["events"]:
            mark = "✔" if ev["detected"] else "✘"
            lines.append(
                f"| `{ev['event_id']}` | {ev['symbol']} | {mark} | {_num(ev['delay_s'])} |"
            )
        lines.append("")

    if report["events_rejected"]:
        lines += ["## Vụ bị loại", "", "| Vụ | Lý do |", "|---|---|"]
        lines += [f"| `{r['event_id']}` | {r['reason']} |" for r in report["events_rejected"]]
        lines.append("")

    lines += [
        "## Đọc kết quả",
        "",
        "- Mỗi version được đo trên cùng tập vụ và cùng ngày đối chứng; so sánh chỉ hợp lệ khi `params` giống nhau.",
        "- Alert `DUMP_PHASE` không tính là phát hiện (xem metrics.py).",
        "- Khoảng tin cậy Wilson 95% phản ánh độ bất định do số vụ ít, không phải độ chính xác của model.",
        "",
    ]
    return "\n".join(lines)
