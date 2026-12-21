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
    assert set(out["features"]) <= set(spec.FEATURE_COLUMNS)
    # the fitted pipeline is a plain Spark PipelineModel: it round-trips through save/load
    from pyspark.ml import PipelineModel

    out["model"].write().overwrite().save(str(tmp_path / "model"))
    assert len(PipelineModel.load(str(tmp_path / "model")).stages) == 4
