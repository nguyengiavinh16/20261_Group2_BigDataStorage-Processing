"""MLS-09: the online scorer must reproduce the offline model exactly. SYNTHETIC data, code tests only."""

import json

import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
xgboost = pytest.importorskip("xgboost")

from cg_ml import scoring  # noqa: E402
from cg_ml.training import dataset as ds  # noqa: E402

MIN = 60_000_000
T0 = 20_000 * ds.DAY_US


def records(n: int = 600) -> list[dict]:
    """SymbolFeatures1m-shaped dicts: normal minutes plus pump minutes, with awkward values."""
    rng = np.random.default_rng(1)
    out = []
    for i in range(n):
        pump = i % 50 < 5
        out.append(
            dict(
                symbol="ABC-USDT",
                exchange="binance",
                window_seconds=60,
                is_complete=True,
                window_start_ts_us=T0 + i * MIN,
                window_end_ts_us=T0 + (i + 1) * MIN,
                trade_count=500 if pump else int(rng.integers(5, 80)),
                volume_usd=1e6 if pump else float(rng.uniform(0, 2e4)),
                baseline_volume_usd=1e4,
                volume_z=30.0 if pump else float(rng.normal()),
                price_change_pct=20.0 if pump else float(rng.normal(0, 1)),
                taker_buy_ratio=0.9 if pump else float(rng.uniform(0.3, 0.7)),
                open=1.0,
                high=1.3 if pump else 1.01,
                low=0.99,
                close=1.05 if pump else 1.0,
                vwap=1.02,
                pump=pump,
            )
        )
    # values the Gold export can really contain
    out[10].update(open=0.0)  # zero price
    out[11].update(vwap=0.0, baseline_volume_usd=0.0)
    out[12].update(baseline_volume_usd=None, volume_z=None)  # baseline not applied yet
    out[13].update(trade_count=0, volume_usd=0.0)
    out[14].update(taker_buy_ratio=None, price_change_pct=None)
    out[15].update(close="1.07", high="1.2")  # numeric strings (CSV exports)
    return out


def train_booster(recs: list[dict], columns=scoring.FEATURE_COLUMNS):
    x = ds.build_features(pd.DataFrame(recs))[list(columns)]
    y = [int(r["pump"]) for r in recs]
    clf = xgboost.XGBClassifier(n_estimators=30, max_depth=3, random_state=0, n_jobs=1)
    clf.fit(x, y)
    return clf


def test_feature_columns_equal_training_columns():
    assert scoring.FEATURE_COLUMNS == ds.FEATURE_COLUMNS


def test_feature_vector_equals_offline_build_features_row_by_row():
    recs = records()
    offline = ds.build_features(pd.DataFrame(recs)).to_numpy(dtype="float64")
    online = np.asarray([scoring.feature_vector(r) for r in recs], dtype="float32")
    np.testing.assert_allclose(online, offline, rtol=1e-5, equal_nan=True)


def test_missing_keys_are_nan_not_errors():
    vec = scoring.feature_vector({"symbol": "ABC-USDT"})
    assert len(vec) == len(scoring.FEATURE_COLUMNS) and all(np.isnan(v) for v in vec)


def test_online_probabilities_equal_offline_predict_proba():
    recs = records()
    clf = train_booster(recs)
    offline = clf.predict_proba(ds.build_features(pd.DataFrame(recs)))[:, 1]
    scorer = scoring.PumpScorer(clf.get_booster(), "cg-pump-model/1", 0.5)
    online = np.asarray([scorer.score(r).probability for r in recs])  # one record at a time
    np.testing.assert_allclose(online, offline, atol=1e-6)
    batch = np.asarray([s.probability for s in scorer.score_many(recs)])
    np.testing.assert_allclose(batch, offline, atol=1e-6)


def test_model_trained_on_other_feature_order_is_rejected():
    recs = records()
    clf = train_booster(recs, columns=tuple(reversed(scoring.FEATURE_COLUMNS)))
    with pytest.raises(scoring.ModelContractError):
        scoring.PumpScorer(clf.get_booster(), "cg-pump-model/9", 0.5)


def test_score_marks_high_and_reason_validates_against_alert_v1():
    contracts = pytest.importorskip("cryptoguard_common.contracts")
    from cryptoguard_common.paths import contracts_dir

    recs = records()
    scorer = scoring.PumpScorer(train_booster(recs).get_booster(), "cg-pump-model/1", 0.5)
    pump = scorer.score(recs[2])  # i % 50 < 5 → pump minute
    calm = scorer.score(recs[30])
    assert pump.is_high and not calm.is_high

    sample = (contracts_dir() / "samples" / "alert.valid.jsonl").read_text().splitlines()[0]
    alert = json.loads(sample)
    alert["reasons"].append(pump.as_reason())
    alert["model_version"] = pump.model_version
    contracts.validate(alert, "alert.v1")  # reason code, number value, "<name>/<version>"


def _tiny_report(threshold: float) -> dict:
    metrics = {"recall": 1.0, "precision": 1.0, "false_alerts_per_day": 0.0}
    return {
        "exchange": "binance",
        "feature_columns": list(scoring.FEATURE_COLUMNS),
        "splits": {
            k: {"rows": 1, "positive_rows": 1, "events": []} for k in ("train", "val", "test")
        },
        "results": {
            "xgboost": {**metrics, "threshold": threshold},
            "isolation_forest": {**metrics, "threshold": 0.5},
            "pump-v1": metrics,
        },
    }


@pytest.fixture
def isolated_mlflow(monkeypatch):
    """MlflowSource.load sets the process-wide tracking URI: put it back so other tests are unaffected."""
    mlflow = pytest.importorskip("mlflow")
    previous = mlflow.get_tracking_uri()
    monkeypatch.setenv("MLFLOW_TRACKING_URI", previous)  # registers undo (also if it was unset)
    yield
    mlflow.set_tracking_uri(previous)


def test_registry_roundtrip_gives_same_scores_version_and_threshold(
    tmp_path, monkeypatch, isolated_mlflow
):
    from sklearn.ensemble import IsolationForest

    from cg_ml.training import train

    recs = records()
    clf = train_booster(recs)
    forest = IsolationForest(n_estimators=5, random_state=0).fit(
        ds.build_features(pd.DataFrame(recs)).fillna(0)
    )
    monkeypatch.chdir(tmp_path)
    uri = f"sqlite:///{tmp_path}/mlflow.db"
    cfg = {"mlflow": {"tracking_uri": uri, "experiment": "t"}}
    train.log_to_mlflow(_tiny_report(0.37), clf, forest, cfg)

    source = scoring.MlflowSource(uri)
    assert source.latest_version() == "1"
    scorer = source.load("1")
    assert scorer.model_version == "cg-pump-model/1" and scorer.threshold == pytest.approx(0.37)
    offline = clf.predict_proba(ds.build_features(pd.DataFrame(recs)))[:, 1]
    online = np.asarray([scorer.score(r).probability for r in recs])
    np.testing.assert_allclose(online, offline, atol=1e-6)


# ---------- reload policy (no MLflow needed) ----------
class FakeSource:
    def __init__(self):
        self.version, self.loads, self.fail = "1", [], False

    def latest_version(self):
        if self.fail:
            raise ConnectionError("registry down")
        return self.version

    def load(self, version):
        self.loads.append(version)
        return scoring.PumpScorer(
            train_booster(records(120)).get_booster(), f"cg-pump-model/{version}", 0.5
        )


class Clock:
    now = 0.0

    def __call__(self):
        return self.now


def test_reload_checks_at_interval_and_swaps_only_on_new_version():
    src, clock = FakeSource(), Clock()
    rs = scoring.ReloadingScorer(src, interval_s=300, clock=clock)
    assert rs.current().model_version == "cg-pump-model/1"
    clock.now = 100
    rs.current()
    assert src.loads == ["1"]  # inside the interval: no registry call
    clock.now = 301
    rs.current()
    assert src.loads == ["1"]  # same version: no reload
    src.version, clock.now = "2", 700
    assert rs.current().model_version == "cg-pump-model/2"


def test_reload_failure_keeps_current_model_and_no_model_is_none():
    src, clock = FakeSource(), Clock()
    rs = scoring.ReloadingScorer(src, interval_s=10, clock=clock)
    src.fail = True
    assert rs.current() is None  # never loaded: detector falls back to rules only
    src.fail, clock.now = False, 20
    assert rs.current().model_version == "cg-pump-model/1"
    src.fail, clock.now = True, 40
    assert rs.current().model_version == "cg-pump-model/1"  # outage keeps the old model


def test_reviewed_champion_pin_wins_over_newer_candidates_and_rollback(monkeypatch):
    from types import SimpleNamespace

    versions = [
        SimpleNamespace(version="1", tags={"validation_status": "approved"}),
        SimpleNamespace(version="2", tags={"validation_status": "approved"}),
        SimpleNamespace(version="3", tags={"validation_status": "awaiting_review"}),
    ]
    aliases = {}
    source = scoring.MlflowSource("sqlite:///unused.db")
    client = SimpleNamespace(
        search_model_versions=lambda *a: versions,
        get_registered_model=lambda *a: SimpleNamespace(aliases=aliases),
    )
    monkeypatch.setattr(source, "_client", lambda: client)
    assert source.latest_version() == "2"
    aliases["champion"] = "1"
    assert source.latest_version() == "1"
    aliases.clear()
    versions[:] = [versions[-1]]
    assert source.latest_version() is None


# ---------- look-back models (cg-pump-model-gold, R4 compare_models) ----------
GOLD = (*scoring.FEATURE_COLUMNS, *scoring.CONTEXT_FEATURES)


def gold_booster(recs: list[dict]):
    rng = np.random.default_rng(0)
    x = pd.DataFrame(rng.normal(size=(len(recs), len(GOLD))), columns=list(GOLD))
    y = [int(r["pump"]) for r in recs]
    return xgboost.XGBClassifier(n_estimators=10, max_depth=2, random_state=0, n_jobs=1).fit(x, y)


def test_look_back_model_needs_and_uses_the_context():
    recs = records(120)
    scorer = scoring.PumpScorer(
        gold_booster(recs).get_booster(), "cg-pump-model-gold/1", 0.9, GOLD, 60
    )
    assert scorer.needs_context and scorer.cooldown_minutes == 60
    with pytest.raises(scoring.ModelContractError):
        scorer.score(recs[0])
    calm, odd = [0.0] * 11, [50.0] * 11
    assert scorer.score(recs[0], calm).probability != scorer.score(recs[0], odd).probability


def test_look_back_list_must_match_the_booster():
    booster = gold_booster(records(120)).get_booster()
    with pytest.raises(scoring.ModelContractError):
        scoring.PumpScorer(booster, "cg-pump-model-gold/1", 0.9)  # 7 features declared, 18 trained
    with pytest.raises(scoring.ModelContractError):
        scoring.PumpScorer(booster, "cg-pump-model-gold/1", 0.9, reversed(GOLD))


def test_registry_decision_json_and_alias(tmp_path, monkeypatch, isolated_mlflow):
    """What R4's compare_models logs: the booster, decision.json on the run, aliases on the version."""
    import mlflow
    import mlflow.xgboost
    from mlflow import MlflowClient

    monkeypatch.chdir(tmp_path)
    uri = f"sqlite:///{tmp_path}/mlflow.db"
    mlflow.set_tracking_uri(uri)
    mlflow.set_experiment("cg-pump-model-gold")
    clf = gold_booster(records(120))
    with mlflow.start_run() as run:
        decision = {
            "config": "xgboost_context",
            "features": list(GOLD),
            "threshold": 0.94,
            "cooldown_minutes": 60,
        }
        mlflow.log_dict(decision, "decision.json")
        info = mlflow.xgboost.log_model(clf.get_booster(), name="model", model_format="json")
    version = mlflow.register_model(info.model_uri, "cg-pump-model-gold").version
    MlflowClient(uri).set_registered_model_alias("cg-pump-model-gold", "champion", version)

    source = scoring.MlflowSource(uri, name="cg-pump-model-gold")
    assert source.resolve("champion") == str(version) and source.resolve("1") == "1"
    scorer = source.load(str(version))
    assert scorer.model_version == f"cg-pump-model-gold/{version}"
    assert scorer.threshold == pytest.approx(0.94) and scorer.cooldown_minutes == 60
    assert scorer.features == GOLD and run.info.run_id
