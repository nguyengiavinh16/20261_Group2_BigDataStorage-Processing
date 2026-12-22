"""Single-event IF mode: synthetic contract-valid data, never project evaluation evidence."""

import copy
import json

import numpy as np
import pandas as pd
import pytest

from cg_ml.training import case_study as cs
from cg_ml.training import check_data, models, train
from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import ContractError, validate
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.timeutil import iso_to_us

MINUTE = 60_000_000
DAY = 86_400_000_000
START = iso_to_us("2020-10-26T00:00:00Z")
EVENT = START + 8 * DAY + 720 * MINUTE


@pytest.fixture
def inputs():
    template = json.loads(
        (contracts_dir() / "samples/symbol_features_1m.valid.jsonl").read_text().splitlines()[0]
    )
    rows = []
    for day in range(10):
        for minute in (690, 719, 720, 721, 751):
            ts = START + day * DAY + minute * MINUTE
            row = template | {
                "symbol": "ABC-USDT",
                "exchange": "binance",
                "window_seconds": 60,
                "window_start_ts_us": ts,
                "window_end_ts_us": ts + MINUTE,
                "computed_at_ts_us": ts + MINUTE,
                "is_complete": True,
                "volume_z": 20.0 if day == 8 and minute == 720 else float(minute % 7),
                "baseline_volume_usd": 100.0,
                "volume_usd": float(minute),
            }
            validate(row, "symbol_features_1m.v1")
            rows.append(row)
    events = [
        {
            "event_id": "case",
            "symbol": "ABC-USDT",
            "exchange": "binance",
            "quote": "USDT",
            "start_ts_us": str(EVENT),
            "has_trade_data": "true",
        },
        {
            "event_id": "unavailable",
            "symbol": "ABC-USDT",
            "exchange": "binance",
            "quote": "USDT",
            "start_ts_us": str(START + 4 * DAY + 720 * MINUTE),
            "has_trade_data": "false",
        },
    ]
    return pd.DataFrame(rows), events


def arguments():
    cfg = load_config()
    return dict(
        symbol="ABC-USDT",
        event_id="case",
        exchange="binance",
        budget=cfg["data_budget"],
        settings=cs.options({"isolation_forest": {"n_estimators": 8}}),
        rule=cfg["detector"]["pump_rule"],
    )


def partition(inputs, **updates):
    opts = arguments() | updates
    return cs.split(
        *inputs,
        **{key: opts[key] for key in ("symbol", "event_id", "exchange", "budget")},
        min_usd_fraction=opts["settings"]["min_usd_fraction"],
    )


def test_split_bounds_the_calendar_budget_purges_known_events_and_holds_out_a_whole_day(inputs):
    splits, selection = partition(inputs)
    before, after = splits["train"].rows, splits["test"].rows
    assert before.window_start_ts_us.min() >= START + 2 * DAY
    assert before.window_end_ts_us.max() <= START + 8 * DAY
    assert after.window_start_ts_us.min() >= START + 8 * DAY
    assert after.window_end_ts_us.max() <= START + 9 * DAY
    assert len(after) == 5 and splits["test"].events[0].event_id == "case"
    assert len(set(before.window_start_ts_us // DAY) | set(after.window_start_ts_us // DAY)) == 7
    assert selection["training_event_windows_removed"] == 3
    assert selection["events_rejected"] == [["unavailable", "no_trade_data_on_binance_vision"]]


@pytest.mark.parametrize(
    "problem",
    [
        "missing_id",
        "duplicate_id",
        "wrong_symbol",
        "no_train",
        "no_test",
        "no_usd",
        "no_baseline",
        "boundary",
    ],
)
def test_invalid_case_studies_fail_before_fitting(inputs, problem):
    frame, events = copy.deepcopy(inputs)
    if problem == "missing_id":
        events[0]["event_id"] = "other"
    elif problem == "duplicate_id":
        events.append(events[0].copy())
    elif problem == "wrong_symbol":
        events[0]["symbol"] = "XYZ-USDT"
    elif problem == "no_train":
        frame = frame[frame.window_start_ts_us >= START + 8 * DAY]
    elif problem == "no_test":
        frame = frame[frame.window_start_ts_us < START + 8 * DAY]
    elif problem == "no_usd":
        frame["volume_usd"] = np.nan
    elif problem == "no_baseline":
        frame["volume_z"] = np.nan
    else:
        events[0]["start_ts_us"] = str(START + 8 * DAY + MINUTE)
    with pytest.raises(ValueError):
        partition((frame, events))


def test_input_contract_is_enforced(inputs):
    inputs[0].loc[0, "volume_usd"] = -1.0
    with pytest.raises(ContractError, match="volume_usd"):
        partition(inputs)


def test_test_values_do_not_influence_model_fit_or_threshold(inputs):
    pytest.importorskip("sklearn")
    first, model, _ = cs.run(*inputs, **arguments())
    changed, events = copy.deepcopy(inputs)
    changed.loc[changed.window_start_ts_us >= START + 8 * DAY, "volume_z"] = 9999.0
    second, other, _ = cs.run(changed, events, **arguments())
    assert (
        first["results"]["isolation_forest"]["threshold"]
        == second["results"]["isolation_forest"]["threshold"]
    )
    before = partition(inputs)[0]["train"].rows
    np.testing.assert_array_equal(
        models.score_isolation_forest(model, before), models.score_isolation_forest(other, before)
    )
    assert first["conclusive"] is first["registered"] is first["auto_promote"] is False
    assert first["threshold_selected_on"] == "training_scores_only"
    assert first["results"]["isolation_forest"]["n_events"] == 1
    assert first["results"]["isolation_forest"]["recall_ci95"][0] < 1


@pytest.mark.parametrize("extension", ["parquet", "csv"])
def test_cli_readiness_training_and_saved_model_roundtrip(
    inputs, tmp_path, monkeypatch, capsys, extension
):
    joblib = pytest.importorskip("joblib")  # ships with scikit-learn, not installed in CI
    frame, events = inputs
    source = tmp_path / f"features.{extension}"
    if extension == "parquet":
        frame.to_parquet(source, index=False)
    else:
        frame.to_csv(source, index=False)
    event_path = tmp_path / "events.csv"
    pd.DataFrame(events).to_csv(event_path, index=False)
    args = [
        "--features",
        str(source),
        "--events",
        str(event_path),
        "--model",
        "isolation-forest",
        "--symbol",
        "ABC-USDT",
        "--event-id",
        "case",
    ]
    assert check_data.main(args) == 0
    assert "exploratory" in capsys.readouterr().out
    monkeypatch.setattr(cs, "git_info", lambda: {"commit": "test", "dirty": False})
    monkeypatch.setattr(
        models, "fit_xgboost", lambda *a, **k: pytest.fail("IF mode must not fit XGBoost")
    )
    monkeypatch.setattr(
        cs, "log_to_mlflow", lambda *a, **k: pytest.fail("offline must not contact MLflow")
    )
    out = tmp_path / "result/report.json"
    train.main([*args, "--no-mlflow", "--out", str(out)])
    report = json.loads(out.read_text())
    saved_scores = pd.read_csv(report["artifacts"]["scores"])
    forest = joblib.load(report["artifacts"]["model"])
    test_rows = partition(inputs)[0]["test"].rows
    np.testing.assert_allclose(
        models.score_isolation_forest(forest, test_rows), saved_scores.isolation_forest_score
    )
    assert report["conclusive"] is False and report["replay_run_id"] is None
    assert report["sources"]["features"]["sha256"]
    assert out.with_suffix(".md").is_file()


def test_case_arguments_cannot_silently_select_a_case_or_register_as_xgboost():
    base = ["--features", "missing", "--events", "missing", "--model", "isolation-forest"]
    for extra in ([], ["--symbol", "ABC-USDT", "--event-id", "case", "--register", "always"]):
        with pytest.raises(SystemExit) as exc:
            train.main(base + extra)
        assert exc.value.code == 2


def test_mlflow_logs_if_artifact_without_creating_a_registered_model(inputs, tmp_path, monkeypatch):
    mlflow = pytest.importorskip("mlflow")
    report, forest, scores = cs.run(*inputs, **arguments())
    frame, events = inputs
    feature_path, event_path = tmp_path / "features.parquet", tmp_path / "events.csv"
    frame.to_parquet(feature_path, index=False)
    pd.DataFrame(events).to_csv(event_path, index=False)
    monkeypatch.setattr(cs, "git_info", lambda: {"commit": "test", "dirty": False})
    report_path = tmp_path / "report.json"
    cs.save(report, forest, scores, report_path, {"features": feature_path, "events": event_path})
    previous_uri = mlflow.get_tracking_uri()
    monkeypatch.setenv("MLFLOW_TRACKING_URI", previous_uri)
    monkeypatch.chdir(tmp_path)
    uri = f"sqlite:///{tmp_path}/mlflow.db"
    cs.log_to_mlflow(
        report, forest, {"mlflow": {"tracking_uri": uri, "experiment": "if-case"}}, report_path
    )
    client = mlflow.MlflowClient(tracking_uri=uri, registry_uri=uri)
    assert list(client.search_registered_models()) == []
    experiment = client.get_experiment_by_name("if-case")
    run = client.search_runs([experiment.experiment_id])[0]
    assert run.data.tags["conclusive"] == "false"
    restored = mlflow.sklearn.load_model(f"runs:/{run.info.run_id}/isolation_forest")
    test_rows = partition(inputs)[0]["test"].rows
    np.testing.assert_allclose(
        models.score_isolation_forest(restored, test_rows),
        models.score_isolation_forest(forest, test_rows),
    )
