"""Fixes from the 2026-12-15 code review (R5 section). Synthetic rows, code tests only."""

import numpy as np
import pandas as pd
import pytest

from cg_ml import provenance
from cg_ml.evaluation.metrics import PumpEvent
from cg_ml.training import dataset as ds
from cg_ml.training import models as m

MIN = 60_000_000
T0 = 20_000 * ds.DAY_US + 12 * 3_600_000_000
EVENT = PumpEvent("e1", "ABC-USDT", "binance", T0)


def frame(first=-10, last=30, volume_z=1.0) -> pd.DataFrame:
    """One window per minute from announce+first to announce+last."""
    return pd.DataFrame(
        {
            "symbol": "ABC-USDT",
            "exchange": "binance",
            "window_start_ts_us": [T0 + i * MIN for i in range(first, last + 1)],
            "volume_z": volume_z,
        }
    )


def test_label_window_is_narrower_than_the_evaluation_window_and_the_gap_is_dropped():
    rows = frame()  # the 41 windows evaluation would count as a hit
    positives = int(ds.label_rows(rows, [EVENT]).sum())
    ambiguous = int(ds.ambiguous_rows(rows, [EVENT]).sum())
    assert (positives, ambiguous) == (13, 28)  # review: 28 of 41 were trained as negatives
    assert positives + ambiguous == 41
    outside = frame(-60, -20)
    assert not ds.ambiguous_rows(outside, [EVENT]).any()  # far from the event: a real negative


def test_pr_auc_does_not_punish_alerting_early_or_late():
    pytest.importorskip("sklearn")
    rows = frame(-10, 30)
    scores = np.where(ds.label_rows(rows, [EVENT]) == 1, 0.9, 0.0)
    split = ds.Split("test", rows, [EVENT])
    assert m.pr_auc(split, scores) == pytest.approx(1.0)
    early = scores.copy()
    early[:5] = 0.95  # high scores in the ambiguous zone before the label window
    assert m.pr_auc(split, early) == pytest.approx(1.0)  # they used to count as false positives


def test_days_covered_ignores_symbol_days_where_no_rule_can_fire():
    rows = pd.concat([frame(volume_z=1.0), frame(volume_z=np.nan).assign(symbol="BTC-USDT")])
    assert m.days_covered(rows) == 1  # BTC-USDT has no baseline: it cannot produce a false alert
    res = m.event_metrics([], ds.Split("t", rows, [EVENT]))
    assert (res["days_covered"], res["symbol_days_total"]) == (1, 2)


def test_isolation_forest_threshold_says_when_the_quantile_is_meaningless():
    threshold, reliable = m.iforest_threshold(np.arange(105.0), 0.999)
    assert reliable is False and threshold == pytest.approx(103.9, abs=0.2)  # ≈ the max of 105 rows
    assert m.iforest_threshold(np.arange(5000.0), 0.999)[1] is True


def test_git_info_names_the_commit_and_never_raises(monkeypatch):
    info = provenance.git_info()
    assert set(info) == {"commit", "dirty"} and isinstance(info["commit"], str)

    def boom(*args, **kwargs):
        raise FileNotFoundError("git")

    monkeypatch.setattr(provenance.subprocess, "run", boom)
    assert provenance.git_info() == {"commit": "unknown", "dirty": None}
