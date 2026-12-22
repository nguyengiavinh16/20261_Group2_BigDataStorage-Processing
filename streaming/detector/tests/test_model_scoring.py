"""DET-11. Exercise the R3/R5 boundary without requiring MLflow for rules-only tests."""

import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from zipfile import ZipFile

import pytest

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import US_PER_SECOND
from detector import model_scoring
from detector.baseline import ScoredFeature
from detector.cases import build_alert
from detector.inflow_simulation import sample
from detector.multibranch import decide, v2_settings
from detector.offline_replay import replay_alerts

VERSION = "cg-pump-model/7"
URI = "sqlite:///det11-test.db"
CFG = load_config("local", env={})["detector"] | {"pipeline": "v2", "v2": {"model": True}}


def _config(version=VERSION, uri=URI):
    return {"detector": CFG | {"model_version": version}, "mlflow": {"tracking_uri": uri}}


def _model(version=VERSION, threshold=0.6, probability=0.6):
    result = SimpleNamespace(model_version=version, threshold=threshold, probability=probability)
    return SimpleNamespace(
        model_version=version, threshold=threshold, score=Mock(return_value=result)
    )


def _alert(feature, prediction):
    validate(feature, "symbol_features_1m.v1")
    decision = decide(
        None,
        ScoredFeature(feature, "redis", "hit"),
        CFG["pump_rule"],
        CFG["dump_rule"],
        gap_us=CFG["case_merge_minutes"] * 60 * US_PER_SECOND,
        detected_at_ts_us=feature["computed_at_ts_us"],
        v2=v2_settings(CFG),
        model=prediction,
    )
    if decision.hit is None:
        return None
    alert = build_alert(
        decision.hit,
        feature,
        decision.progress.case.case_id,
        model_version=decision.model_version,
        detected_at_ts_us=feature["computed_at_ts_us"],
    )
    validate(alert, "alert.v1")
    return alert


@pytest.mark.parametrize("version", [None, 1, "", "cg-pump-model/latest", "cg-pump-model/0", "x/1"])
def test_missing_or_unpinned_model_never_contacts_registry(monkeypatch, version):
    load = Mock()
    monkeypatch.setattr(model_scoring, "_load", load)
    assert model_scoring.load_scorer(_config(version)) is None
    assert model_scoring.load_scorer(_config(uri="")) is None
    load.assert_not_called()


@pytest.mark.parametrize("threshold", [None, True, 0, -0.1, 1.1, float("nan")])
def test_invalid_registry_metadata_falls_back_to_rules(monkeypatch, threshold):
    fake = Mock(side_effect=[_model(threshold=threshold), _model(version="cg-pump-model/8")])
    monkeypatch.setattr(model_scoring, "_load", fake)
    assert model_scoring.load_scorer(_config()) is None
    assert model_scoring.load_scorer(_config()) is None


def test_one_load_logged_threshold_and_exact_decision_key(monkeypatch):
    feature = sample("symbol_features_1m")
    load = Mock(return_value=_model())
    monkeypatch.setattr(model_scoring, "_load", load)
    monkeypatch.setenv("CG_DETECTOR__MODEL_VERSION", VERSION)
    monkeypatch.setenv("CG_DETECTOR__MODEL_EXCHANGE", feature["exchange"])
    monkeypatch.setenv("CG_MLFLOW__TRACKING_URI", URI)
    scorer = model_scoring.load_scorer()
    prediction = scorer.score(feature)
    alert = _alert(feature, prediction)
    assert alert["model_version"] == VERSION
    assert alert["reasons"][-1] == {"code": "MODEL_SCORE_HIGH", "value": 0.6, "threshold": 0.6}
    replay = feature | {"replay_run_id": "different-run"}
    assert _alert(replay, prediction)["model_version"] is None
    quiet = feature | {"volume_z": 0.0}
    assert _alert(quiet, scorer.score(quiet)) is None
    load.assert_called_once_with(URI, "cg-pump-model", "7")


def test_demo_only_scores_complete_replay_minutes_at_its_own_venue(monkeypatch):
    version = "cg-pump-model-demo/3"
    model = _model(version, probability=0.59)
    monkeypatch.setattr(model_scoring, "_load", Mock(return_value=model))
    scorer = model_scoring.load_scorer(_config(version))
    feature = sample("symbol_features_1m")
    assert scorer.score(feature) is None
    replay = feature | {"replay_run_id": "test-demo"}
    for patch in (
        {"exchange": "ALL"},
        {"exchange": "okx"},
        {"is_complete": False},
        {"window_seconds": 300},
        {"volume_z": None},
        {"baseline_volume_usd": 0},
        {"taker_buy_ratio": None},
        {"volume_usd": None},
    ):
        assert scorer.score(replay | patch) is None
    model.score.assert_not_called()
    prediction = scorer.score(replay)
    assert prediction.probability == 0.59
    assert _alert(replay, prediction)["model_version"] is None


def test_offline_replay_only_loads_when_enabled_and_once_per_trial(monkeypatch):
    load = Mock(return_value=_model())
    monkeypatch.setattr(model_scoring, "_load", load)
    monkeypatch.setenv("CG_MLFLOW__TRACKING_URI", URI)
    feature = sample("symbol_features_1m") | {"replay_run_id": "det11-trial"}
    validate(feature, "symbol_features_1m.v1")
    row = ScoredFeature(feature, "snapshot", "hit")
    cfg = _config()["detector"]
    control = replay_alerts([row], cfg | {"v2": {"model": False}})
    load.assert_not_called()
    alerts = replay_alerts([row, row], cfg)
    load.assert_called_once_with(URI, "cg-pump-model", "7")
    assert len(alerts) == len(control) == 1
    assert control[0]["model_version"] is None and alerts[0]["model_version"] == VERSION
    validate(alerts[0], "alert.v1")


def test_registry_and_scoring_errors_are_nonfatal(monkeypatch):
    fake = _model()
    load = Mock(side_effect=[ImportError(), ConnectionError(), fake])
    monkeypatch.setattr(model_scoring, "_load", load)
    assert model_scoring.load_scorer(_config()) is None
    assert model_scoring.load_scorer(_config()) is None
    scorer = model_scoring.load_scorer(_config())
    feature = sample("symbol_features_1m")
    fake.score.side_effect = [
        RuntimeError(),
        _model(probability=float("nan")).score.return_value,
        _model(threshold=0.7).score.return_value,
        _model(version="cg-pump-model/8").score.return_value,
        _model().score.return_value,
    ]
    for _ in range(4):
        assert scorer.score(feature) is None
    assert scorer.score(feature).model_version == VERSION


@pytest.mark.integration
def test_r5_demo_registry_round_trip(monkeypatch, tmp_path):
    """Re-register only the known R5 demo XGBoost JSON in an isolated local registry."""
    archive = os.environ.get("CG_DETECTOR_TEST_R5_MLRUNS")
    if not archive:
        pytest.skip("set CG_DETECTOR_TEST_R5_MLRUNS to R5's ml/mlruns.zip at da9901d")
    import mlflow
    import mlflow.xgboost
    import xgboost as xgb

    from cg_ml.scoring import PumpScorer

    with ZipFile(archive) as bundle:
        model = "mlruns/1/models/m-9c75996808f84763a30a54702afaab53/artifacts/model.json"
        report = "mlruns/1/f48e4aa68bdb44f1b2262c16ac6d0b4c/artifacts/training_report.json"
        booster = xgb.Booster()
        booster.load_model(bytearray(bundle.read(model)))
        training = json.loads(bundle.read(report))
    name = training["registered_model_name"]
    threshold = training["results"]["xgboost"]["threshold"]
    assert name == "cg-pump-model-demo" and training["evaluation_mode"] == "single_day_demo"
    monkeypatch.chdir(tmp_path)
    uri = f"sqlite:///{tmp_path.as_posix()}/mlflow.db"
    previous = mlflow.get_tracking_uri()
    try:
        mlflow.set_tracking_uri(uri)
        mlflow.set_experiment("r3-det11")
        with mlflow.start_run():
            mlflow.log_param("xgb_threshold", threshold)
            info = mlflow.xgboost.log_model(
                booster,
                name="model",
                registered_model_name=name,
                model_format="json",
                pip_requirements=["xgboost-cpu==3.2.0"],
            )
    finally:
        mlflow.set_tracking_uri(previous)

    version = f"{name}/{info.registered_model_version}"
    scorer = model_scoring.load_scorer(_config(version, uri))
    assert mlflow.get_tracking_uri() == previous
    feature = sample("symbol_features_1m") | {"replay_run_id": "r5-demo"}
    prediction = scorer.score(feature)
    expected = PumpScorer(booster, version, threshold).score(feature)
    assert expected.is_high and prediction.probability == expected.probability
    alert = _alert(feature, prediction)
    assert alert["model_version"] == version
    assert alert["reasons"][-1] == expected.as_reason()

    monkeypatch.setenv("CG_MLFLOW__TRACKING_URI", uri)
    cfg = _config(version)["detector"]
    alerts = replay_alerts([ScoredFeature(feature, "snapshot", "hit")], cfg)
    assert len(alerts) == 1 and alerts[0]["model_version"] == version
    assert alerts[0]["reasons"][-1] == expected.as_reason()
    validate(alerts[0], "alert.v1")

    # Optional historical replay. The demo was fitted on GTO, so this is a parity
    # test of serving and fusion only, never an independent model evaluation.
    if captures := os.environ.get("CG_DETECTOR_TEST_R5_CAPTURES"):
        reference = PumpScorer(booster, version, threshold)
        for event in ("GTO", "GVT"):
            capture = json.loads((Path(captures) / f"{event}-1.json").read_bytes())
            _check_replay(capture["features"], cfg, reference)


def _check_replay(features, cfg, reference):
    rows = [ScoredFeature(item["record"], "snapshot", "hit") for item in features]
    for row in rows:
        validate(row.feature, "symbol_features_1m.v1")
    predictions = {}
    for row, expected in zip(rows, reference.score_many(r.feature for r in rows), strict=True):
        if row.feature["exchange"] == "binance":
            predictions[row.feature["window_start_ts_us"]] = expected
    enabled = cfg | {"v2": {"model": True, "preset": "e10"}}
    alerts = replay_alerts(rows, enabled)
    control = replay_alerts(rows, cfg | {"v2": {"model": False, "preset": "e10"}})
    assert alerts and len(alerts) == len(control)
    enriched = 0
    for alert, plain in zip(alerts, control, strict=True):
        validate(alert, "alert.v1")
        for key in ("window_start_ts_us", "exchange", "alert_type"):
            assert alert[key] == plain[key]
        if alert["exchange"] == "binance" and alert["alert_type"] == "PUMP_SUSPECTED":
            expected = predictions[alert["window_start_ts_us"]]
            assert expected.is_high and alert["model_version"] == expected.model_version
            assert alert["reasons"][-1] == expected.as_reason()
            enriched += 1
        else:
            assert alert["model_version"] is None
    assert enriched > 0


@pytest.mark.integration
def test_gto_flink_worker_scores_from_registry(monkeypatch):
    """Use a pinned local R5 demo registry and a disposable replay broker."""
    from detector.demo import _run_once, equivalence_key
    from detector.historical_data import event_catalog, load_historical_data
    from detector.offline_replay import replay_records

    if os.getenv("CG_DETECTOR_TEST_MODEL_KAFKA") != "1":
        pytest.skip("set CG_DETECTOR_TEST_MODEL_KAFKA=1 for the GTO worker test")
    monkeypatch.setenv("CG_KAFKA__BOOTSTRAP_SERVERS", os.environ["CG_DETECTOR_TEST_KAFKA"])
    monkeypatch.setenv("CG_REDIS__REPLAY_URL", os.environ["CG_DETECTOR_TEST_REDIS_URL"])
    monkeypatch.setenv("CG_DETECTOR__PIPELINE", "v2")
    monkeypatch.setenv("CG_DETECTOR__V2__PRESET", "e10")
    monkeypatch.setenv("CG_DETECTOR__V2__MODEL", "true")
    cfg = load_config("local")
    version = cfg["detector"]["model_version"]
    assert version.startswith("cg-pump-model-demo/")
    data = load_historical_data(
        Path(os.environ["CG_DETECTOR_TEST_ARCHIVE"]),
        cfg["data_budget"],
        event_catalog()["GTO"],
        cache_only=True,
    )
    summary, actual = _run_once(cfg, data, speed=0)
    summary.pop("alert_rows")
    enriched = []
    for item in actual["alerts"]:
        alert = item["record"]
        validate(alert, "alert.v1")
        if alert["exchange"] == "binance" and alert["alert_type"] == "PUMP_SUSPECTED":
            assert alert["model_version"] == version
            reason = alert["reasons"][-1]
            assert reason["code"] == "MODEL_SCORE_HIGH" and reason["value"] >= reason["threshold"]
            enriched.append(reason)
        else:
            assert alert["model_version"] is None
    assert enriched
    expected = replay_records(data, cfg["detector"], "python-check")
    for kind in expected:
        assert equivalence_key(actual[kind]) == equivalence_key(expected[kind], offline=True)
    print("MODEL_RESULT", json.dumps(summary | {"model_version": version, "scores": enriched}))
