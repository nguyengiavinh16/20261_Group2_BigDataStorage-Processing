import json

import pytest

pytest.importorskip("pandas")

from cg_ml.evaluation.events import EventSet  # noqa: E402
from cg_ml.evaluation.metrics import PumpEvent  # noqa: E402
from cg_ml.evaluation.report import build_report  # noqa: E402
from cg_ml.training import dataset as ds  # noqa: E402


def test_zero_alert_version_is_reported_as_a_miss_with_its_run_id():
    report = build_report(
        [],
        EventSet([PumpEvent("e", "ABC-USDT", "binance", 123)], []),
        days_covered=1,
        run_id="run-zero",
        expected_versions=["pump-v1"],
    )
    assert report["run_id"] == "run-zero"
    assert report["versions"]["pump-v1"]["detected_events"] == 0
    assert report["versions"]["pump-v1"]["recall"] == 0
    json.dumps(report, allow_nan=False)


def test_near_midnight_event_support_is_purged_from_other_splits():
    from ml.tests.test_training import synthetic

    frame, events = synthetic(4)
    # Event just before the validation boundary still belongs entirely to train.
    edge = PumpEvent(
        "edge",
        "ABC-USDT",
        "binance",
        events[2].start_ts_us // ds.DAY_US * ds.DAY_US - 3 * 60_000_000,
    )
    events = [*events, edge]
    splits = ds.time_split(frame, events)
    for split in splits.values():
        if edge not in split.events:
            ts = split.rows.window_start_ts_us
            assert not ts.between(
                edge.start_ts_us - ds.LABEL_BEFORE_US, edge.start_ts_us + ds.LABEL_AFTER_US
            ).any()
