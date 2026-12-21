"""Spark MLlib retraining job (scaffold, owner R5): Gold features (+ synthetic runs) → GBT + KMeans →
MLflow challenger → champion if the gate passes. Logic lives in cg_ml.mllib.spec (unit-tested).

Submitted by the Airflow DAG ml_retrain_daily as a SparkApplication (image cg-mltrain:dev = cg-batch +
ml/src + mlflow-skinny). Local run (needs Spark + the Iceberg catalog, e.g. inside the cg-batch image):

  PYTHONPATH=batch/src:ml/src python ml/src/cg_ml/jobs/train_mllib.py --as-of 2026-12-20 --no-mlflow

Inputs : cg.gold.symbol_features_1m (window_days ending at --as-of), cg.gold.pump_cases (has_trade_data),
         each --synthetic dir from `python -m replay.inject` (features.jsonl + labels.csv).
Outputs: MLflow run (params, metrics, Spark PipelineModel, KMeans centres) registered as
         <mllib.model_name> with alias `challenger`; alias `champion` moves only when spec.decide() passes.
TODO(R5): tune features/params, add the scoring side (R4 streaming job reads the `champion` alias).
TODO(R4): add a `source` column to gold.symbol_features_1m so live and history can be weighted apart.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
from dataclasses import replace
from datetime import date, datetime, timezone

from cg_ml.mllib import spec

KEYS = ["domain", "symbol", "exchange", "window_start_ts_us"]
GOLD_SOURCE_COLS = [
    "symbol", "exchange", "window_seconds", "window_start_ts_us", "trade_count", "volume_usd",
    "open", "high", "low", "close", "vwap", "price_change_pct", "taker_buy_ratio", "volume_z",
    "baseline_volume_usd", "is_complete",
]  # fmt: skip


def _day_us(d: date) -> int:
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp()) * 1_000_000


def load_rows(spark, cfg: dict, plan: spec.Plan, as_of: date, synthetic: list[str]):
    """Gold rows of the window + synthetic rows, one schema: KEYS + GOLD_SOURCE_COLS."""
    from pyspark.sql import functions as sf

    start, end = plan.window(as_of)
    gold = (
        spark.table(f"{cfg['iceberg']['catalog_name']}.gold.symbol_features_1m")
        .where(
            (sf.col("window_seconds") == 60)
            & sf.col("exchange").isin(list(plan.exchanges))
            & sf.col("window_start_ts_us").between(_day_us(start), _day_us(end) + spec.DAY_US - 1)
        )
        .select(*GOLD_SOURCE_COLS)
        .withColumn("domain", sf.lit("gold"))
    )
    frames = [gold]
    for path in synthetic:
        frames.append(
            spark.read.json(f"{path.rstrip('/')}/features.jsonl")
            .select(*GOLD_SOURCE_COLS)
            .withColumn("domain", sf.lit(f"synthetic:{path}"))
        )
    rows = frames[0]
    for f in frames[1:]:
        rows = rows.unionByName(f)
    return rows.where(sf.col("is_complete"))


def load_events(spark, cfg: dict, synthetic: list[str]) -> list[spec.Event]:
    cases = (
        spark.table(f"{cfg['iceberg']['catalog_name']}.gold.pump_cases")
        .where("has_trade_data")
        .select("pump_id", "symbol", "exchange", "announce_ts_us", "source")
        .collect()
    )
    events = [
        spec.Event(r.pump_id, r.symbol, r.exchange, int(r.announce_ts_us), r.source) for r in cases
    ]
    for path in synthetic:
        for r in spark.read.csv(f"{path.rstrip('/')}/labels.csv", header=True).collect():
            events.append(
                spec.Event(
                    r.pump_id,
                    r.symbol,
                    r.exchange,
                    int(r.announce_ts_us),
                    r.source,
                    f"synthetic:{path}",
                )
            )
    return events


def label_and_split(spark, rows, events: list[spec.Event], plan: spec.Plan):
    """Adds features (FEATURE_SQL), label (1/0/NULL = ambiguous) and split (train/test/NULL = purged)."""
    from pyspark.sql import functions as sf
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    feats = rows.selectExpr(
        *KEYS, *[f"{expr} AS {name}" for name, expr in spec.FEATURE_SQL.items()]
    )
    schema = StructType(
        [StructField(n, t) for n, t in (("e_domain", StringType()), ("e_symbol", StringType()),
                                        ("e_exchange", StringType()), ("announce_ts_us", LongType()))]
    )  # fmt: skip
    ev = spark.createDataFrame(
        [(e.domain, e.symbol, e.exchange or "ALL", e.announce_ts_us) for e in events], schema
    )
    d = sf.col("window_start_ts_us") - sf.col("announce_ts_us")
    lab = (
        feats.select(*KEYS)
        .join(
            ev,
            (sf.col("domain") == sf.col("e_domain"))
            & (sf.col("symbol") == sf.col("e_symbol"))
            & ((sf.col("e_exchange") == "ALL") | (sf.col("e_exchange") == sf.col("exchange")))
            & d.between(
                -plan.ambiguous_before_min * spec.MINUTE_US,
                plan.ambiguous_after_min * spec.MINUTE_US,
            ),
            "left",
        )
        .groupBy(*KEYS)
        .agg(
            sf.max(
                sf.when(
                    d.between(
                        -plan.label_before_min * spec.MINUTE_US,
                        plan.label_after_min * spec.MINUTE_US,
                    ),
                    1,
                ).otherwise(0)
            ).alias("pos"),
            sf.max(sf.col("announce_ts_us").isNotNull().cast("int")).alias("near"),
        )  # fmt: skip
        .select(
            *KEYS,
            sf.when(sf.col("pos") == 1, 1.0)
            .when(sf.col("near") == 1, None)
            .otherwise(0.0)
            .alias("label"),
        )
    )
    days = sorted(
        {datetime.fromtimestamp(r[0] / 1e6, tz=timezone.utc).date()
         for r in feats.select("window_start_ts_us").distinct().collect()}
    )  # fmt: skip
    cutoff = spec.holdout_cutoff_us(days, plan)
    purge = cutoff - plan.purge_min * spec.MINUTE_US
    split = (
        sf.when(sf.col("window_start_ts_us") >= cutoff, "test")
        .when(sf.col("window_start_ts_us") >= purge, None)
        .otherwise("train")
    )
    return feats.join(lab, KEYS).withColumn("split", split), cutoff


def fit_evaluate(spark, data, events: list[spec.Event], cutoff_us: int, plan: spec.Plan) -> dict:
    """Train GBT (+ KMeans anomaly model) on split=train, evaluate on split=test. Returns a dict with
    the fitted models, metrics and the features actually used (all-NULL columns are dropped)."""
    from pyspark.ml import Pipeline, PipelineModel
    from pyspark.ml.classification import GBTClassifier
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as sf

    train = data.where((sf.col("split") == "train") & sf.col("label").isNotNull())
    test = data.where(sf.col("split") == "test")
    counts = {r["label"]: r["count"] for r in train.groupBy("label").count().collect()}
    n_pos, n_neg = int(counts.get(1.0, 0)), int(counts.get(0.0, 0))
    w_pos = spec.class_weight(n_pos, n_neg)
    non_null = train.select([sf.count(c).alias(c) for c in spec.FEATURE_COLUMNS]).first().asDict()
    used = [c for c in spec.FEATURE_COLUMNS if non_null[c] > 0]
    imputed = [f"{c}__i" for c in used]
    prep = Pipeline(
        stages=[
            Imputer(inputCols=used, outputCols=imputed, strategy="median"),
            VectorAssembler(inputCols=imputed, outputCol="raw_features"),
            StandardScaler(inputCol="raw_features", outputCol="features"),
        ]
    ).fit(train)
    train_x = prep.transform(train).withColumn(
        "w", sf.when(sf.col("label") == 1.0, w_pos).otherwise(1.0)
    )
    g = plan.gbt
    gbt = GBTClassifier(
        labelCol="label", featuresCol="features", weightCol="w",
        maxIter=int(g.get("max_iter", 50)), maxDepth=int(g.get("max_depth", 4)),
        stepSize=float(g.get("step_size", 0.1)), seed=int(g.get("seed", 42)),
    ).fit(train_x)  # fmt: skip
    model = PipelineModel(stages=[*prep.stages, gbt])

    k = plan.kmeans
    normals = train_x.where(sf.col("label") == 0.0)
    km = KMeans(featuresCol="features", k=int(k.get("k", 8)), seed=int(k.get("seed", 42))).fit(
        normals
    )
    centres = [c.tolist() for c in km.clusterCenters()]

    @sf.udf("double")
    def nearest(v):
        x = v.toArray()
        return float(min(math.dist(x, c) for c in centres))

    dist_cut = normals.select(nearest("features").alias("d")).approxQuantile(
        "d", [float(k.get("quantile", 0.999))], 0.001
    )[0]

    scored = model.transform(test).withColumn("p", vector_to_array("probability")[1])
    scored = scored.withColumn("anomaly", nearest("features"))
    labelled = scored.where(sf.col("label").isNotNull())
    has_both = labelled.select("label").distinct().count() == 2
    pr_auc = (
        BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction",
                                      metricName="areaUnderPR").evaluate(labelled)
        if has_both else float("nan")
    )  # fmt: skip
    test_events = [e for e in events if e.announce_ts_us >= cutoff_us]
    to_tuples = lambda df: [(r.symbol, r.exchange, int(r.window_start_ts_us), r.domain)  # noqa: E731
                            for r in df.select("symbol", "exchange", "window_start_ts_us", "domain")
                            .limit(20_000).collect()]  # fmt: skip
    gbt_m = spec.event_metrics(to_tuples(scored.where(sf.col("p") >= plan.threshold)), test_events,
                               plan.holdout_days, plan)  # fmt: skip
    km_m = spec.event_metrics(to_tuples(scored.where(sf.col("anomaly") > dist_cut)), test_events,
                              plan.holdout_days, plan)  # fmt: skip
    metrics = {
        "train_rows": float(n_pos + n_neg), "train_positive_rows": float(n_pos),
        "test_rows": float(test.count()), "pr_auc": pr_auc,
        **gbt_m,
        **{f"kmeans_{key}": v for key, v in km_m.items()},
        "kmeans_distance_cut": float(dist_cut),
    }  # fmt: skip
    return {"model": model, "kmeans": km, "centres": centres, "metrics": metrics, "features": used}


def log_to_mlflow(
    result: dict, plan: spec.Plan, as_of: date, dfs_tmpdir: str, dry_run: bool
) -> dict:
    """Log + register the challenger; move `champion` when spec.decide() allows it."""
    import mlflow
    import mlflow.spark
    from mlflow import MlflowClient

    mlflow.set_experiment(plan.model_name)
    client = MlflowClient()
    with mlflow.start_run(run_name=f"mllib-{as_of.isoformat()}") as run:
        mlflow.log_params({"as_of": as_of.isoformat(), "window_days": plan.window_days,
                           "holdout_days": plan.holdout_days, "features": ",".join(result["features"]),
                           "synthetic_dirs": ",".join(plan.synthetic_dirs),
                           **{f"gbt_{k}": v for k, v in plan.gbt.items()},
                           **{f"kmeans_{k}": v for k, v in plan.kmeans.items()}})  # fmt: skip
        mlflow.log_metrics({k: v for k, v in result["metrics"].items() if not math.isnan(v)})
        mlflow.log_dict(
            {"centres": result["centres"], "features": result["features"]}, "kmeans.json"
        )
        info = mlflow.spark.log_model(
            result["model"], artifact_path="model", registered_model_name=plan.model_name,
            dfs_tmpdir=dfs_tmpdir,
        )  # fmt: skip
        version = str(info.registered_model_version)
        client.set_registered_model_alias(plan.model_name, "challenger", version)
        try:
            champ = client.get_model_version_by_alias(plan.model_name, "champion")
            champion = client.get_run(champ.run_id).data.metrics
        except Exception:  # no champion yet
            champion = None
        promote, reasons = spec.decide(result["metrics"], champion, plan)
        mlflow.set_tags({"gate": "pass" if promote else "fail", "gate_reasons": "; ".join(reasons)})
        if promote and not dry_run:
            client.set_registered_model_alias(plan.model_name, "champion", version)
        return {"run_id": run.info.run_id, "version": version, "promoted": promote and not dry_run,
                "reasons": reasons}  # fmt: skip


def main(argv: list[str] | None = None) -> int:
    from cg_batch.spark_session import get_spark
    from cryptoguard_common.config import load_config

    p = argparse.ArgumentParser(description="Spark MLlib retraining (R5)")
    p.add_argument("--as-of", type=date.fromisoformat, default=datetime.now(timezone.utc).date())
    p.add_argument(
        "--synthetic", action="append", default=[], help="dir from replay.inject (repeatable)"
    )
    p.add_argument("--no-mlflow", action="store_true", help="train + evaluate, print metrics only")
    p.add_argument("--dry-run", action="store_true", help="register the challenger, never promote")
    a = p.parse_args(argv)

    cfg = load_config()
    plan = spec.Plan.from_config(cfg)
    synthetic = [*plan.synthetic_dirs, *a.synthetic]
    plan = replace(plan, synthetic_dirs=tuple(synthetic))
    spark = get_spark("cg-ml-train-mllib", cfg)
    try:
        rows = load_rows(spark, cfg, plan, a.as_of, synthetic)
        events = load_events(spark, cfg, synthetic)
        data, cutoff = label_and_split(spark, rows, events, plan)
        result = fit_evaluate(spark, data.cache(), events, cutoff, plan)
        out = {
            "as_of": a.as_of.isoformat(),
            "metrics": result["metrics"],
            "features": result["features"],
        }
        if not a.no_mlflow and os.environ.get("MLFLOW_TRACKING_URI"):
            bucket = cfg["storage"]["bucket"]
            out["mlflow"] = log_to_mlflow(
                result, plan, a.as_of, f"s3a://{bucket}/tmp/ml/mlflow-dfs", a.dry_run
            )
        print(json.dumps(out, default=str))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
