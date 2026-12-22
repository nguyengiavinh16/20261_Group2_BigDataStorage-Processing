"""Spark MLlib job on synthetic labelled data from replay.inject (R2 → R5 hand-off). Skips without
pyspark/Java (CI); run it in the Spark image, e.g. `make test-mllib` (docker, see Makefile)."""

import random
from dataclasses import replace

import pytest

pytest.importorskip("pyspark")

from cg_ml.jobs import train_mllib  # noqa: E402
from cg_ml.mllib import spec  # noqa: E402
from cryptoguard_common.config import load_config  # noqa: E402
from replay.inject import build  # noqa: E402

M = spec.MINUTE_US
T0 = 1_797_100_800_000_000  # 2026-12-13 00:00 UTC


def _real(days: int = 5, per_min: int = 3) -> list[dict]:
    rng, price, out = random.Random(11), 50.0, []
    for m in range(days * 1440):
        for k in range(per_min):
            price *= 1 + rng.gauss(0, 0.0007)
            qty = rng.uniform(1, 3)
            tid = str(m * per_min + k)
            ts = T0 + m * M + k * (M // per_min)
            out.append({"schema_version": "1.0", "event_id": f"binance:XYZUSDT:{tid}",
                        "exchange": "binance", "symbol": "XYZ-USDT", "base": "XYZ", "quote": "USDT",
                        "native_symbol": "XYZUSDT", "trade_id": tid, "price": price, "qty": qty,
                        "quote_qty": price * qty, "quote_qty_usd": price * qty,
                        "taker_side": "buy" if rng.random() < 0.5 else "sell",
                        "event_ts_us": ts, "ingest_ts_us": ts + 100_000, "replay_run_id": None})  # fmt: skip
    return out


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[1]").appName("test-mllib")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate())  # fmt: skip
    yield s
    s.stop()


def test_gbt_and_kmeans_find_injected_pumps(spark, tmp_path):
    _, feats, labels = build(_real(), run_id="syn-spark", events=12, seed=3)
    domain = "synthetic:mem"
    rows = spark.createDataFrame(
        [{c: f.get(c) for c in train_mllib.GOLD_SOURCE_COLS} | {"domain": domain} for f in feats]
    )
    events = [spec.Event(r["pump_id"], r["symbol"], r["exchange"], r["announce_ts_us"], "synthetic", domain)
              for r in labels]  # fmt: skip
    plan = replace(spec.Plan.from_config(load_config()), holdout_days=2,
                   gbt={"max_iter": 20, "max_depth": 3, "seed": 1}, kmeans={"k": 4, "seed": 1, "quantile": 0.99})  # fmt: skip
    data, cutoff = train_mllib.label_and_split(spark, rows, events, plan)
    splits = {r["split"]: r["count"] for r in data.groupBy("split").count().collect()}
    assert splits.get("train", 0) > 0 and splits.get("test", 0) > 0
    out = train_mllib.fit_evaluate(spark, data.cache(), events, cutoff, plan)
    m = out["metrics"]
    assert m["train_positive_rows"] > 0 and m["test_events"] > 0
    assert m["event_recall"] >= 0.5, m
    assert m["pr_auc"] > 0.3, m
    assert m["synthetic_pr_auc"] == m["pr_auc"] and m["real_test_events"] == 0
    assert not spec.decide(m, None, plan)[0]
    assert set(out["features"]) <= set(spec.FEATURE_COLUMNS)
    # the fitted pipeline is a plain Spark PipelineModel: it round-trips through save/load
    from pyspark.ml import PipelineModel

    out["model"].write().overwrite().save(str(tmp_path / "model"))
    assert len(PipelineModel.load(str(tmp_path / "model")).stages) == 4


def _minute(t, source="binance_vision", spike=False):
    return {
        "symbol": "XYZ-USDT",
        "exchange": "binance",
        "window_seconds": 60,
        "window_start_ts_us": t,
        "computed_at_ts_us": t + M,
        "is_complete": True,
        "source": source,
        "trade_count": 100 if spike else 4,
        "volume_usd": 500.0 if spike else 12.0,
        "baseline_volume_usd": 10.0,
        "volume_z": 11.0 if spike else (t // M % 7) / 10,
        "price_change_pct": 20.0 if spike else 0.1,
        "taker_buy_ratio": 0.9 if spike else 0.5,
        "open": 10.0,
        "high": 12.0,
        "low": 9.0,
        "close": 12.0 if spike else 10.0,
        "vwap": 10.0,
    }


@pytest.fixture
def gold(spark, monkeypatch):
    from datetime import date

    from cg_ml.mllib.data import day_us

    cfg = load_config()
    cfg["mllib"].update(
        holdout_days=1,
        gbt={"max_iter": 3, "max_depth": 2},
        kmeans={"k": 2},
        analyst_table="reviews",
    )
    plan = spec.Plan.from_config(cfg)
    day = date(2026, 12, 20)
    t = day_us(day)
    old = t - 25 * spec.DAY_US
    live = t - spec.DAY_US
    rows = [_minute(old + i * M, spike=58 <= i <= 70) for i in range(120)]
    rows += [_minute(live + i * M, "live") for i in range(30)]
    rows += [_minute(t + i * M, spike=58 <= i <= 70) for i in range(120)]
    rows += [_minute(t + i * M, "live", 158 <= i <= 170) for i in range(130, 210)]
    rows += [
        _minute(t + spec.DAY_US),
        _minute(t, "replay"),
        _minute(t + 3 * M) | {"is_complete": False},
        _minute(old, "live"),
        _minute(t + 5 * M) | {"window_seconds": 300},
        _minute(t),
    ]

    def event(i, ts, source="pump_dataset"):
        return {
            "pump_id": i,
            "symbol": "XYZ-USDT",
            "exchange": "binance",
            "source": source,
            "has_trade_data": True,
            "announce_ts_us": ts,
        }

    catalog = cfg["iceberg"]["catalog_name"]
    frames = {
        f"{catalog}.gold.symbol_features_1m": spark.createDataFrame(rows),
        f"{catalog}.gold.pump_cases": spark.createDataFrame(
            [
                event("old", old + 60 * M),
                event("test", t + 60 * M),
                event("future", t + 2 * spec.DAY_US),
                event("absent", t + 500 * M),
                event("disabled", t + 100 * M) | {"has_trade_data": False},
            ]
        ),
        "reviews": spark.createDataFrame(
            [
                event("confirmed", t + 160 * M, "analyst") | {"label": 1},
                event("negative", t + 200 * M, "analyst") | {"label": 0},
            ]
        ),
    }
    monkeypatch.setattr(spark, "table", frames.__getitem__)
    events = train_mllib.load_events(spark, cfg, [], day)
    raw = train_mllib.load_rows(spark, cfg, plan, day, [], events).cache()
    data, cut = train_mllib.label_and_split(spark, raw, events, plan, day)
    data.cache()
    try:
        yield day, raw, data, events, cut, plan
    finally:
        data.unpersist()
        raw.unpersist()


def test_sources_history_and_analyst(spark, gold):
    day, raw, data, events, cut, plan = gold
    assert {e.pump_id for e in events} == {"old", "test", "absent", "confirmed", "negative"}
    assert raw.count() == 350
    assert data.where("source='live' AND label=0").count() == 1
    assert data.where("source='live' AND label=1").count() == 13
    assert data.where("split='train' AND label=1").count() == 13
    assert data.where("split='test' AND source='binance_vision'").count() == 120
    assert data.where("split='train' AND source='live'").count() == 30
    assert data.where("split='test' AND label=1").count() == 26
    # An event just before the split cannot contribute positive rows on the test side.
    boundary = spec.Event("edge", "XYZ-USDT", "binance", cut - M, "pump_dataset")
    edge, _ = train_mllib.label_and_split(spark, raw, [boundary], plan, day)
    assert edge.where("split='test' AND label=1").count() == 0
    assert edge.where("split='test' AND window_start_ts_us < " + str(cut + 30 * M)).count() == 0


def test_registry_and_scoring(spark, gold, tmp_path, monkeypatch):
    mlflow = pytest.importorskip("mlflow")
    pytest.importorskip("sqlalchemy")
    from cg_ml.mllib.registry import load_champion, log_to_mlflow
    from cg_ml.mllib.scoring import score_gold

    day, raw, data, events, cut, plan = gold
    original = mlflow.get_tracking_uri()
    monkeypatch.chdir(tmp_path)
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/tracking.db")
    dfs = str(tmp_path / "dfs")
    try:
        out = train_mllib.fit_evaluate(spark, data, events, cut, plan)
        m = out["metrics"]
        assert m["kmeans_train_rows"] == 30 and m["train_positive_rows"] == 13
        assert m["test_events"] == 2 and m["event_recall"] == 1 and m["pr_auc"] > 0.9
        assert m["rule_event_recall"] == 1 and m["live_unmatched_per_day"] == 0
        assert m["precision_at_10"] == 1
        client = mlflow.MlflowClient()
        dry = log_to_mlflow(out, plan, day, dfs, True)
        assert not dry["promoted"] and not dry["reasons"]
        assert "champion" not in client.get_registered_model(plan.model_name).aliases
        first = log_to_mlflow(out, plan, day, dfs, False)
        assert first["promoted"]
        v, model, bundle = load_champion(plan.model_name, dfs)
        assert str(v) == first["version"]
        sample = raw.where("window_start_ts_us=" + str(cut + 60 * M))
        scored = score_gold(model, sample, bundle).first()
        assert scored.pump_alert
        again = score_gold(out["model"], sample, out["bundle"]).first()
        assert scored.pump_probability == pytest.approx(again.pump_probability)
        assert scored.anomaly_distance == pytest.approx(again.anomaly_distance)
        # Make stored metrics misleading. The comparison must still recompute on the same holdout.
        client.log_metric(first["run_id"], "pr_auc", 0.01, step=1)
        tie = log_to_mlflow(out, plan, day, dfs, False)
        assert not tie["promoted"] and tie["compared_version"] == first["version"]
        assert client.get_run(tie["run_id"]).data.metrics["champion_pr_auc"] == pytest.approx(
            m["pr_auc"]
        )
        aliases = client.get_registered_model(plan.model_name).aliases
        assert str(aliases["champion"]) == first["version"]
        assert str(aliases["challenger"]) == tie["version"]
    finally:
        mlflow.set_tracking_uri(original)
        mlflow.set_experiment("Default")


def test_live_only_is_anomaly_diagnostic(spark):
    from datetime import date

    from cg_ml.mllib.data import day_us

    plan = replace(spec.Plan.from_config(load_config()), holdout_days=1, kmeans={"k": 2})
    day = date(2026, 12, 19)
    t = day_us(day)
    rows = spark.createDataFrame(
        [
            _minute(t + offset + i * M, "live") | {"domain": "live"}
            for offset in (-spec.DAY_US, 0)
            for i in range(15)
        ]
    )
    data, cut = train_mllib.label_and_split(spark, rows, [], plan, day)
    data.cache()
    try:
        out = train_mllib.fit_evaluate(spark, data, [], cut, plan)
        assert out["bundle"]["kind"] == "kmeans"
        assert out["metrics"]["train_rows"] == 0
        assert out["metrics"]["kmeans_train_rows"] == 15
        assert out["metrics"]["live_days"] == 1
        assert not spec.decide(out["metrics"], None, plan)[0]
    finally:
        data.unpersist()


def test_r2_files_respect_time_and_domain(spark, monkeypatch, tmp_path):
    from datetime import date

    from cg_ml.mllib.data import day_us
    from replay.inject import write

    day = date(2026, 12, 20)
    t = day_us(day)
    cfg = load_config()
    plan = spec.Plan.from_config(cfg)
    catalog = cfg["iceberg"]["catalog_name"]
    raw = spark.createDataFrame([_minute(t, "live")])
    cases = spark.createDataFrame(
        [],
        "pump_id string, symbol string, exchange string, announce_ts_us long, source string, has_trade_data boolean",
    )
    monkeypatch.setattr(
        spark,
        "table",
        {
            f"{catalog}.gold.symbol_features_1m": raw,
            f"{catalog}.gold.pump_cases": cases,
        }.__getitem__,
    )
    label = {
        "pump_id": "r2",
        "symbol": "XYZ-USDT",
        "exchange": "binance",
        "announce_ts_us": t,
        "source": "synthetic",
        "has_trade_data": True,
    }
    samples = [_minute(t, spike=True), _minute(t + spec.DAY_US), _minute(t - 20 * spec.DAY_US)]
    for row in samples:
        row.pop("source")
    write(tmp_path, [], samples, [label])
    dirs = [str(tmp_path)]
    events = train_mllib.load_events(spark, cfg, dirs, day)
    rows = train_mllib.load_rows(spark, cfg, plan, day, dirs, events)
    data, _ = train_mllib.label_and_split(spark, rows, events, plan, day)
    assert {(r.source, r.label) for r in data.collect()} == {("synthetic", 1.0), ("live", None)}


def test_legacy_spark_provenance_and_short_diagnostic(spark):
    from cg_ml.training.provenance import recover_spark

    rows = spark.createDataFrame([_minute(T0 + i * M, "live") for i in range(10)]).drop("source")
    silver = spark.createDataFrame(
        [("XYZ-USDT", "binance", T0 + i * M + j, "live") for i in range(10) for j in range(4)],
        "symbol string, exchange string, event_ts_us long, source string",
    )
    tagged = recover_spark(rows, lambda: silver).cache()
    assert tagged.where("source='live'").count() == 10
    from pyspark.sql import functions as sf

    data = tagged.withColumn("matches", sf.array().cast("array<string>")).withColumn(
        "label", sf.lit(None).cast("double")
    )
    split, cut = train_mllib.live_diagnostic(data, 0.2)
    assert cut == T0 + 8 * M and split.where("split='test'").count() == 2
    with pytest.raises(ValueError, match="unresolved"):
        recover_spark(rows, lambda: silver.limit(1))
    tagged.unpersist()


def test_sklearn_comparison_uses_identical_holdout(spark, gold):
    pytest.importorskip("sklearn")
    from cg_ml.mllib.scoring import prepare_holdout

    _, _, data, events, cut, plan = gold
    test, eligible = prepare_holdout(data, events, cut, plan)
    result = {"test": test, "events": eligible, "features": list(spec.FEATURE_COLUMNS)}
    cfg = load_config()
    cfg["mllib"]["comparison"] = {
        "xgboost": {"n_estimators": 5},
        "isolation_forest": {"n_estimators": 10},
    }
    comparison = train_mllib.compare_sklearn(data, result, plan, cfg)
    assert comparison["test_rows"] == test.count()
    assert comparison["xgboost"]["positive_rows"] == 13
    assert comparison["isolation_forest"]["train_rows"] == 30
    assert comparison["metrics"]["xgboost_real_test_events"] == 2
    assert comparison["metrics"]["xgboost_test_rows"] == test.count()
    assert comparison["metrics"]["xgboost_event_recall"] == 1
    cfg["mllib"]["comparison"]["max_rows"] = 1
    with pytest.raises(ValueError, match="exceeds max_rows"):
        train_mllib.compare_sklearn(data, result, plan, cfg)
