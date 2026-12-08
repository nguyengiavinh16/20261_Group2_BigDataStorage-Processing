from datetime import datetime, timezone

import pytest

from cg_ml.evaluation.events import EventSet, Rejected
from cg_ml.evaluation.metrics import PumpEvent
from cg_ml.evaluation.report import (
    ReplayRunError,
    build_report,
    check_single_replay_run,
    render_markdown,
    wilson_ci,
)

MIN = 60_000_000
T0 = 1_794_812_400_000_000
FIXED = datetime(2026, 11, 30, tzinfo=timezone.utc)


def alert(symbol, start, *, run="run-1", rule="pump-v1", model=None, risk=0.9, exchange="binance"):
    return {
        "alert_id": f"{symbol}-{start}-{rule}-{model}",
        "symbol": symbol,
        "exchange": exchange,
        "alert_type": "PUMP_SUSPECTED",
        "risk_score": risk,
        "window_start_ts_us": start,
        "window_end_ts_us": start + MIN,
        "rule_version": rule,
        "model_version": model,
        "replay_run_id": run,
    }


EVENTS = EventSet(
    events=[
        PumpEvent("e1", "ABC-USDT", "binance", T0),
        PumpEvent("e2", "XYZ-USDT", "binance", T0 + 3 * 60 * MIN),
    ],
    rejected=[Rejected("e9", "quote_not_usd:BTC")],
)


def test_wilson_matches_known_values():
    lo, hi = wilson_ci(5, 10)
    assert lo == pytest.approx(0.2366, abs=1e-3) and hi == pytest.approx(0.7634, abs=1e-3)
    lo, hi = wilson_ci(0, 10)
    assert lo == 0.0 and hi == pytest.approx(0.2775, abs=1e-3)
    assert wilson_ci(0, 0) == (None, None)


def test_single_run_check_refuses_live_and_mixed_alerts():
    assert check_single_replay_run([]) is None
    assert check_single_replay_run([alert("ABC-USDT", T0)]) == "run-1"
    with pytest.raises(ReplayRunError):
        check_single_replay_run([alert("ABC-USDT", T0, run=None)])  # live alert
    with pytest.raises(ReplayRunError):
        check_single_replay_run([alert("ABC-USDT", T0, run="a"), alert("XYZ-USDT", T0, run="b")])


def test_report_compares_versions_on_same_events():
    alerts = [
        alert("ABC-USDT", T0 + MIN),  # v1 detects e1 (delay = window_end - start = 2 min)
        alert("QQQ-USDT", T0),  # v1 false alert
        alert("XYZ-USDT", T0 + 3 * 60 * MIN, rule="pump-v2", model="cg-pump-model/3"),
    ]
    rep = build_report(alerts, EVENTS, days_covered=4, generated_at=FIXED)
    v1 = rep["versions"]["pump-v1"]
    v2 = rep["versions"]["pump-v2 + cg-pump-model/3"]
    assert v1["recall"] == 0.5 and v1["detected_events"] == 1
    assert v1["median_delay_s"] == 120.0
    assert v1["false_alerts_per_day"] == 0.25  # 1 false alert / 4 symbol-days
    assert v2["recall"] == 0.5 and v2["detected_events"] == 1
    assert rep["run_id"] == "run-1"
    assert rep["events_rejected"] == [{"event_id": "e9", "reason": "quote_not_usd:BTC"}]


def test_report_warns_on_small_sample_and_empty_run():
    rep = build_report([alert("ABC-USDT", T0)], EVENTS, days_covered=1, generated_at=FIXED)
    assert any("không đủ để kết luận" in w for w in rep["warnings"])
    empty = build_report([], EVENTS, days_covered=1, generated_at=FIXED)
    assert empty["run_id"] is None and any("không có alert" in w for w in empty["warnings"])


def test_report_needs_days_and_events():
    with pytest.raises(ValueError):
        build_report([], EVENTS, days_covered=0)
    with pytest.raises(ValueError):
        build_report([], EventSet([], []), days_covered=1)


def test_markdown_contains_table_per_version_and_event_detail():
    rep = build_report(
        [alert("ABC-USDT", T0 + MIN)], EVENTS, days_covered=2, generated_at=FIXED
    )
    md = render_markdown(rep)
    assert "| Version | Alert pump |" in md
    assert "`pump-v1`" in md and "Chi tiết theo vụ" in md
    assert "| `e1` | ABC-USDT | ✔ | 120.0 |" in md
    assert "| `e2` | XYZ-USDT | ✘ | — |" in md
    assert "Vụ bị loại" in md
