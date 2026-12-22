"""MLS-08 one-day demo: preserve the event, expose in-sample scope and isolate its registry."""

import json

import pytest

pd = pytest.importorskip("pandas")
np = pytest.importorskip("numpy")

from cg_ml.evaluation.events import EventSet  # noqa: E402
from cg_ml.training import dataset as ds  # noqa: E402
from cg_ml.training import train  # noqa: E402
from cg_ml.training.check_data import main as check_data  # noqa: E402
from cryptoguard_common.config import load_config  # noqa: E402


def single_day():
    from ml.tests.test_training import synthetic

    return synthetic(1)


def test_plan_keeps_event_intact_and_excludes_all_other_dates_and_symbols():
    frame, events = single_day()
    future = frame.assign(
        window_start_ts_us=frame.window_start_ts_us + ds.DAY_US,
        window_end_ts_us=frame.window_end_ts_us + ds.DAY_US,
    )
    past = frame.assign(
        window_start_ts_us=frame.window_start_ts_us - ds.DAY_US,
        window_end_ts_us=frame.window_end_ts_us - ds.DAY_US,
    )
    unrelated = frame.assign(symbol="XYZ-USDT")
    plan = ds.single_day_plan(
        pd.concat([past, frame, future, unrelated]), events, min_normal_rows=20, guard_minutes=10
    )
    assert set(plan.supervised_fit.rows.window_start_ts_us // ds.DAY_US) == {
        events[0].start_ts_us // ds.DAY_US
    }
    original = ds.single_day_plan(frame, events, min_normal_rows=20, guard_minutes=10)
    pd.testing.assert_frame_equal(plan.supervised_fit.rows, original.supervised_fit.rows)
    assert set(plan.normal_train.rows.symbol) == {events[0].symbol}
    assert plan.normal_train.rows.window_end_ts_us.max() <= events[0].start_ts_us - 10 * 60_000_000
    assert (
        plan.normal_train.rows.window_end_ts_us.max()
        <= plan.diagnostic.rows.window_start_ts_us.min()
    )
    assert plan.diagnostic.rows.window_start_ts_us.max() < future.window_start_ts_us.min()
    assert ds.label_rows(plan.normal_train.rows, events).sum() == 0
    assert ds.label_rows(plan.diagnostic.rows, events).sum() == ds.label_rows(frame, events).sum()
    assert plan.supervised_fit.events == events
    assert (
        ds.label_rows(plan.supervised_fit.rows, events).sum() == ds.label_rows(frame, events).sum()
    )


def test_plan_requires_prior_normals_and_keeps_strict_split_available():
    frame, events = single_day()
    after = frame[frame.window_start_ts_us >= events[0].start_ts_us]
    with pytest.raises(ValueError, match="pre-event normal windows"):
        ds.single_day_plan(after, events, min_normal_rows=20, guard_minutes=10)
    with pytest.raises(ValueError, match=">= 3 different days"):
        train.run(
            frame,
            EventSet(events, []),
            rule=load_config()["detector"]["pump_rule"],
            split_mode="event_time",
        )


def write_inputs(tmp_path):
    frame, events = single_day()
    features = tmp_path / "features.parquet"
    cases = tmp_path / "cases.parquet"
    frame.assign(source="binance_vision").to_parquet(features)
    pd.DataFrame(
        [
            dict(
                pump_id=e.event_id,
                symbol=e.symbol,
                exchange=e.exchange,
                announce_ts_us=e.start_ts_us,
                has_trade_data=True,
            )
            for e in events
        ]
    ).to_parquet(cases)
    return features, cases


def test_check_data_accepts_one_day_but_strict_mode_rejects_it(tmp_path, capsys):
    features, cases = write_inputs(tmp_path)
    args = ["--features", str(features), "--events", str(cases)]
    assert check_data(args) == 0
    output = capsys.readouterr().out
    assert "single_day_demo" in output and "in-sample" in output
    assert check_data([*args, "--split-mode", "event_time"]) == 1


def test_single_day_cli_trains_both_models_without_claiming_holdout(tmp_path):
    pytest.importorskip("xgboost")
    pytest.importorskip("sklearn")
    features, cases = write_inputs(tmp_path)
    out = tmp_path / "training.json"
    train.main(
        [
            "--features",
            str(features),
            "--events",
            str(cases),
            "--out",
            str(out),
            "--no-mlflow",
            "--run-id",
            "one-day",
        ]
    )
    report = json.loads(out.read_text())
    assert report["evaluation_mode"] == "single_day_demo"
    assert report["data_scope"] == "event_utc_day_only"
    assert report["conclusive"] is False
    assert report["independent_test_events"] == 0
    assert report["results"]["xgboost"]["evaluation_scope"] == "in_sample_diagnostic"
    assert report["results"]["xgboost"]["threshold_source"] == "configured_fixed_probability"
    assert set(report["results"]) == {"xgboost", "isolation_forest", "pump-v1"}
    assert set(report["splits"]) == {"normal_train", "supervised_fit", "diagnostic"}


def test_demo_registry_is_separate_and_online_scores_match(tmp_path, monkeypatch):
    pytest.importorskip("xgboost")
    mlflow = pytest.importorskip("mlflow")
    from cg_ml.scoring import MlflowSource

    frame, events = single_day()
    report, xgb, forest = train.run(
        frame, EventSet(events, []), rule=load_config()["detector"]["pump_rule"]
    )
    monkeypatch.chdir(tmp_path)
    uri = f"sqlite:///{tmp_path}/mlflow.db"
    previous = mlflow.get_tracking_uri()
    try:
        train.log_to_mlflow(
            report, xgb, forest, {"mlflow": {"tracking_uri": uri, "experiment": "demo"}}
        )
        assert MlflowSource(uri).latest_version() is None
        demo = MlflowSource(uri, name=train.DEMO_MODEL_NAME)
        assert demo.latest_version() == "1"
        scorer = demo.load("1")
        sample = frame.iloc[580:620]
        actual = [s.probability for s in scorer.score_many(sample.to_dict("records"))]
        np.testing.assert_allclose(
            actual, xgb.predict_proba(ds.build_features(sample))[:, 1], atol=1e-6
        )
        assert scorer.model_version == "cg-pump-model-demo/1"
    finally:
        mlflow.set_tracking_uri(previous)
