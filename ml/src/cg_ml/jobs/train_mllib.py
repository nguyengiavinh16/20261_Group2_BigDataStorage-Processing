"""MLS-08. Daily full refit from Gold, invoked by the existing ml_retrain_daily DAG."""

from __future__ import annotations

import argparse
import json
import math
import os
from dataclasses import asdict, replace
from datetime import date, datetime, timezone
from pathlib import Path

from cg_ml.mllib import spec
from cg_ml.mllib.data import GOLD_SOURCE_COLS as GOLD_SOURCE_COLS
from cg_ml.mllib.data import label_and_split, load_events, load_rows
from cg_ml.mllib.registry import log_to_mlflow
from cg_ml.mllib.scoring import distance, evaluate, prepare_holdout


def fit_evaluate(spark, data, events, cutoff_us, plan):
    """Fit only on training rows. Unreviewed live minutes never receive a GBT target."""
    from pyspark.ml import Pipeline, PipelineModel
    from pyspark.ml.classification import GBTClassifier
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler
    from pyspark.sql import functions as sf

    # Spark seeds cluster initialisation per partition. Keep the same physical input
    # order after both the Silver recovery join and a direct read of tagged Gold.
    order = ["window_start_ts_us", "exchange", "symbol", "domain"]
    train = (
        data.where("split='train' AND (label IS NOT NULL OR size(matches)=0)")
        .repartition(spark.sparkContext.defaultParallelism, *order)
        .sortWithinPartitions(*order)
    )
    counts = train.groupBy("source", "label").count().collect()
    n_pos = sum(r["count"] for r in counts if r.label == 1)
    n_neg = sum(r["count"] for r in counts if r.label == 0)
    live = sum(r["count"] for r in counts if r.source == "live" and r.label != 1)
    if not live and not n_neg:
        raise ValueError("no normal training windows before holdout and purge")
    non_null = train.select([sf.count(c).alias(c) for c in spec.FEATURE_COLUMNS]).first().asDict()
    used = [c for c in spec.FEATURE_COLUMNS if non_null[c] > 0]
    if not used:
        raise ValueError("no usable training features")
    imputed = [f"{c}__i" for c in used]
    prep = Pipeline(
        stages=[
            Imputer(inputCols=used, outputCols=imputed, strategy="median"),
            VectorAssembler(inputCols=imputed, outputCol="raw_features"),
            StandardScaler(inputCol="raw_features", outputCol="features"),
        ]
    ).fit(train)
    x = prep.transform(train).cache()
    metrics = {
        "train_rows": float(n_pos + n_neg),
        "train_positive_rows": float(n_pos),
        "train_negative_rows": float(n_neg),
        "live_normal_rows": float(live),
    }
    try:
        normals = x.where("source='live' AND size(matches)=0" if live else "label=0")
        k = plan.kmeans
        distinct = normals.select("features").distinct().limit(int(k.get("k", 8))).count()
        if distinct < 2:
            raise ValueError("KMeans needs at least two distinct normal windows")
        km = KMeans(
            featuresCol="features",
            k=distinct,
            seed=int(k.get("seed", 42)),
            maxIter=int(k.get("max_iter", 20)),
        ).fit(normals)
        centres = [c.tolist() for c in km.clusterCenters()]
        dist_cut = normals.select(distance(centres).alias("d")).approxQuantile(
            "d", [float(k.get("quantile", 0.999))], 0.0001
        )[0]
        metrics.update(kmeans_distance_cut=float(dist_cut), kmeans_train_rows=float(live or n_neg))
        final = km
        importance = {}
        if n_pos and n_neg:
            weight = spec.class_weight(n_pos, n_neg)
            metrics["positive_weight"] = weight
            labelled = x.where(sf.col("label").isNotNull()).withColumn(
                "w", sf.when(sf.col("label") == 1.0, weight).otherwise(1.0)
            )
            g = plan.gbt
            final = GBTClassifier(
                labelCol="label",
                featuresCol="features",
                weightCol="w",
                maxIter=int(g.get("max_iter", 50)),
                maxDepth=int(g.get("max_depth", 4)),
                stepSize=float(g.get("step_size", 0.1)),
                seed=int(g.get("seed", 42)),
            ).fit(labelled)
            importance = dict(zip(used, final.featureImportances.toArray().tolist(), strict=True))
        model = PipelineModel(stages=[*prep.stages, final])
    finally:
        x.unpersist()

    bundle = {
        "kind": "gbt" if importance else "kmeans",
        "features": used,
        "centres": centres,
        "distance_cut": float(dist_cut),
        "threshold": plan.threshold,
        "exchanges": list(plan.exchanges),
        "feature_sql": spec.FEATURE_SQL,
        "normal_source": "live" if live else "labelled_controls",
        "cutoff_us": cutoff_us,
    }
    test, eligible = prepare_holdout(data, events, cutoff_us, plan)
    metrics.update(evaluate(model, test, eligible, plan, bundle, baseline=True))
    return {
        "model": model,
        "kmeans": km,
        "centres": centres,
        "features": used,
        "metrics": metrics,
        "bundle": bundle,
        "test": test,
        "events": eligible,
        "importance": importance,
        "event_log": [asdict(e) for e in eligible],
    }


def live_diagnostic(data, fraction):
    """Keep complete minutes together. This split is exclusively for unlabelled KMeans."""
    from pyspark.sql import functions as sf

    clean = data.where("source='live' AND size(matches)=0 AND label IS NULL")
    mins = clean.select("window_start_ts_us").distinct()
    n = mins.count()
    if n < 2 or not 0 < fraction < 1:
        raise ValueError("need distinct live train/test minutes and a valid holdout fraction")
    cutoff = (
        mins.orderBy(sf.desc("window_start_ts_us"))
        .limit(math.ceil(n * fraction))
        .agg(sf.min("window_start_ts_us"))
        .first()[0]
    )
    return clean.withColumn(
        "split", sf.when(sf.col("window_start_ts_us") < cutoff, "train").otherwise("test")
    ), cutoff


def compare_sklearn(data, result, plan, cfg):
    """Optional bounded driver-side fit, scored by the same Spark holdout evaluator."""
    from pyspark.sql import functions as sf

    from cg_ml.mllib.comparison import comparison_options, fit_baselines
    from cg_ml.mllib.data import KEYS
    from cg_ml.mllib.scoring import evaluate_scored

    options = comparison_options(cfg)
    limit = int(options["max_rows"])
    if limit <= 0:
        raise ValueError("comparison max_rows must be positive")
    selected = data.where(
        "(split='train' AND (label IS NOT NULL OR size(matches)=0)) OR split='test'"
    ).select(*KEYS, "split", "source", "label", "matches", *result["features"])
    local = selected.orderBy(*KEYS).limit(limit + 1).toPandas()
    if len(local) > limit:
        raise ValueError(f"comparison exceeds max_rows={limit}; use a smaller snapshot")
    predictions, info = fit_baselines(
        local.loc[local.split.eq("train")],
        local.loc[local.split.eq("test")],
        result["features"],
        plan,
        options,
    )
    spark = data.sparkSession
    scores = spark.createDataFrame(
        predictions.to_dict("records"),
        "domain string, symbol string, exchange string, window_start_ts_us long, "
        "forest_score double, xgb_probability double",
    )
    scored = (
        result["test"]
        .join(scores, KEYS)
        .withColumn("pump_probability", sf.col("xgb_probability"))
        .withColumn("rawPrediction", sf.col("xgb_probability"))
    )
    flags = {"forest_": sf.col("forest_score") > info["isolation_forest"]["threshold"]}
    if info["xgboost"]["status"] == "fit":
        flags[""] = sf.col("pump_probability") >= plan.threshold
    metrics = evaluate_scored(scored, result["events"], flags)
    info["metrics"] = {
        (k if "forest_" in k else "xgboost_" + k): v if math.isfinite(v) else None
        for k, v in metrics.items()
    }
    info["evaluation_scope"] = "same_mllib_holdout"
    return info


def main(argv: list[str] | None = None) -> int:
    from cg_batch.spark_session import get_spark
    from cryptoguard_common.config import load_config

    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--as-of", type=date.fromisoformat)
    p.add_argument(
        "--scores-out",
        type=Path,
        help="local snapshot only, save holdout distances and flags as CSV",
    )
    p.add_argument("--data-dir", type=Path, help="R4 snapshot with gold/ and silver/ (local Spark)")
    p.add_argument(
        "--live-only", action="store_true", help="live-only KMeans diagnostic; no promotion"
    )
    p.add_argument(
        "--synthetic", action="append", default=[], help="replay.inject directory (repeatable)"
    )
    p.add_argument("--no-mlflow", action="store_true", help="train and evaluate offline")
    p.add_argument("--dry-run", action="store_true", help="register challenger without promotion")
    p.add_argument(
        "--compare-sklearn",
        action="store_true",
        help="bounded IsolationForest/XGBoost comparison on the identical train/holdout split",
    )
    a = p.parse_args(argv)
    cfg = load_config()
    plan = spec.Plan.from_config(cfg)
    synthetic = list(dict.fromkeys(d.rstrip("/") for d in (*plan.synthetic_dirs, *a.synthetic)))
    plan = replace(plan, synthetic_dirs=tuple(synthetic))
    if a.scores_out and not a.data_dir:
        p.error("--scores-out is for local snapshots only")
    if a.live_only and synthetic:
        p.error("--live-only excludes replay directories")
    if a.data_dir:
        from pyspark.sql import SparkSession

        if not a.as_of:
            p.error("set --as-of to the last available day in the snapshot")
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("cg-ml-snapshot")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    else:
        a.as_of = a.as_of or datetime.now(timezone.utc).date()
        spark = get_spark("cg-ml-train-mllib", cfg)
    try:
        if a.live_only and a.data_dir and not (a.data_dir / "gold/pump_cases.parquet").exists():
            events = []
        else:
            events = load_events(spark, cfg, synthetic, a.as_of, a.data_dir)
        rows = load_rows(spark, cfg, plan, a.as_of, synthetic, events, a.data_dir, a.live_only)
        data, cutoff = label_and_split(spark, rows, events, plan, a.as_of)
        data = data.cache()
        diagnostic = a.live_only or (
            data.where("source != 'live' OR split='train'").isEmpty()
            and not data.where("source='live'").isEmpty()
        )
        if diagnostic:
            data, cutoff = live_diagnostic(
                data, float(cfg["mllib"].get("live_holdout_fraction", 0.2))
            )
            data = data.cache()
        result = fit_evaluate(spark, data, events, cutoff, plan)
        result["bundle"]["split_mode"] = "live_diagnostic" if diagnostic else "calendar"
        if a.compare_sklearn:
            result["comparison"] = compare_sklearn(data, result, plan, cfg)
        out = {
            "as_of": a.as_of.isoformat(),
            "kind": result["bundle"]["kind"],
            "cutoff_us": cutoff,
            "split_mode": result["bundle"]["split_mode"],
            "metrics": {k: v if math.isfinite(v) else None for k, v in result["metrics"].items()},
            "features": result["features"],
        }
        if "comparison" in result:
            out["comparison"] = result["comparison"]
        if out["kind"] == "gbt":
            passed, reasons = spec.decide(result["metrics"], None, plan)
            out["absolute_gate"] = {"passed": passed, "reasons": reasons}
        else:
            out["absolute_gate"] = {"passed": False, "reasons": ["KMeans diagnostic only"]}
        if a.scores_out:
            from pyspark.sql import functions as sf

            from cryptoguard_common.timeutil import us_to_iso

            scores = (
                result["model"]
                .transform(result["test"])
                .withColumn("anomaly_distance", distance(result["centres"]))
                .withColumn(
                    "flagged", sf.col("anomaly_distance") > result["bundle"]["distance_cut"]
                )
                .select(
                    "symbol",
                    "exchange",
                    "window_start_ts_us",
                    "source",
                    "domain",
                    "anomaly_distance",
                    "flagged",
                )
                .orderBy("window_start_ts_us", "symbol", "exchange", "domain")
                .toPandas()
            )
            scores["utc"] = scores.window_start_ts_us.map(us_to_iso)
            a.scores_out.parent.mkdir(parents=True, exist_ok=True)
            scores.to_csv(a.scores_out, index=False)
        if not a.no_mlflow:
            import mlflow

            mlflow.set_tracking_uri(
                os.environ.get("MLFLOW_TRACKING_URI") or cfg["mlflow"]["tracking_uri"]
            )
            bucket = cfg["storage"]["bucket"]
            out["mlflow"] = log_to_mlflow(
                result,
                plan,
                a.as_of,
                None if a.data_dir else f"s3a://{bucket}/tmp/ml/mlflow-dfs",
                a.dry_run or bool(a.data_dir),
            )
        print(json.dumps(out, allow_nan=False))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
