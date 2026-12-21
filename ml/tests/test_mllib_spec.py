import math
from datetime import date, datetime, timezone

import pytest

from cg_ml.mllib import spec
from cryptoguard_common.config import load_config

M = spec.MINUTE_US
PLAN = spec.Plan.from_config(load_config())


def test_plan_reads_config_and_window_is_inclusive():
    assert PLAN.model_name and PLAN.holdout_days < PLAN.window_days
    start, end = PLAN.window(date(2026, 12, 20))
    assert end == date(2026, 12, 20) and (end - start).days == PLAN.window_days - 1


def test_features_match_the_sklearn_path():
    pd = pytest.importorskip("pandas")
    from cg_ml.training.dataset import FEATURE_COLUMNS, build_features

    assert spec.FEATURE_COLUMNS == FEATURE_COLUMNS
    rows = [
        {"price_change_pct": 3.0, "volume_z": 7.5, "taker_buy_ratio": 0.8, "trade_count": 40,
         "volume_usd": 5000.0, "baseline_volume_usd": 1000.0, "open": 100.0, "high": 104.0,
         "low": 99.0, "close": 103.0, "vwap": 102.0},
        {"price_change_pct": 0.0, "volume_z": None, "taker_buy_ratio": None, "trade_count": 1,
         "volume_usd": None, "baseline_volume_usd": 0.0, "open": 0.0, "high": 1.0, "low": 1.0,
         "close": 1.0, "vwap": 0.0},
    ]  # fmt: skip
    ref = build_features(pd.DataFrame(rows))
    for i, r in enumerate(rows):
        mine = spec.feature_row(r)
        for c in FEATURE_COLUMNS:
            want = float(ref.iloc[i][c])
            if math.isnan(want):
                assert mine[c] is None, c
            else:
                assert mine[c] == pytest.approx(want, rel=1e-5), c


def test_label_bands_and_domains_never_mix():
    ev = [spec.Event("p1", "XYZ-USDT", "binance", 1_000 * M, "pump_dataset"),
          spec.Event("s1", "XYZ-USDT", "binance", 5_000 * M, "synthetic", "synthetic:run1")]  # fmt: skip
    lab = lambda t, dom="gold", ex="binance": spec.label(t * M, "XYZ-USDT", ex, ev, PLAN, dom)  # noqa: E731
    assert lab(998) == 1 and lab(1_010) == 1  # [-2, +10] min
    assert lab(995) is None and lab(1_025) is None  # ambiguous band: dropped from training
    assert lab(1_100) == 0
    assert lab(1_000, ex="okx") == 0  # exchange-specific event
    assert lab(5_000) == 0  # synthetic event does not label gold rows
    assert lab(5_000, "synthetic:run1") == 1
    assert lab(1_000, "synthetic:run1") == 0


def test_holdout_cutoff_and_purge():
    days = [date(2026, 12, d) for d in (14, 15, 16, 17, 18, 19, 20)]
    cut = spec.holdout_cutoff_us(days, PLAN)
    first_test = sorted(days)[-PLAN.holdout_days]
    assert (
        cut == int(datetime(*first_test.timetuple()[:3], tzinfo=timezone.utc).timestamp()) * 10**6
    )
    assert spec.split_of(cut, cut, PLAN) == "test"
    assert spec.split_of(cut - 1, cut, PLAN) is None
    assert spec.split_of(cut - (PLAN.purge_min + 1) * M, cut, PLAN) == "train"
    with pytest.raises(ValueError):
        spec.holdout_cutoff_us(days[: PLAN.holdout_days], PLAN)


def test_class_weight_needs_positives():
    assert spec.class_weight(10, 990) == 99.0
    assert spec.class_weight(10, 5) == 1.0
    with pytest.raises(ValueError, match="no positive"):
        spec.class_weight(0, 100)


def test_event_metrics_count_hits_and_false_alerts():
    ev = [spec.Event("p1", "XYZ-USDT", "binance", 1_000 * M, "x")]
    alerts = [
        ("XYZ-USDT", "binance", 995 * M, "gold"),  # early but inside ambiguous band: hit
        ("XYZ-USDT", "binance", 1_200 * M, "gold"),  # false
        ("XYZ-USDT", "binance", 1_000 * M, "synthetic:r"),
    ]  # other domain: false
    m = spec.event_metrics(alerts, ev, test_days=2, plan=PLAN)
    assert m["event_recall"] == 1.0 and m["alerts"] == 3 and m["false_alerts_per_day"] == 1.0
    assert math.isnan(spec.event_metrics([], [], 1, PLAN)["event_recall"])


def test_gate_blocks_weak_or_worse_challengers():
    good = {"test_events": 5, "event_recall": 0.8, "false_alerts_per_day": 1.0, "pr_auc": 0.6}
    assert spec.decide(good, None, PLAN) == (True, [])
    assert spec.decide(good, {"pr_auc": 0.5}, PLAN)[0]
    ok, why = spec.decide(good, {"pr_auc": 0.9}, PLAN)
    assert not ok and "below champion" in why[0]
    ok, why = spec.decide(good | {"test_events": 0, "event_recall": float("nan")}, None, PLAN)
    assert not ok and len(why) == 2
