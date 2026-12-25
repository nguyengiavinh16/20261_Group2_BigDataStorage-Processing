"""Train several pump models on the same historical pumps, compare them and register the best one (MLS-08).

Second task of the Airflow DAG ml_retrain_daily. The `train` task judges its model on the last 3 days, where no
pump is labelled, so it cannot rank models. This job ranks them on the labelled pumps stored in MinIO:

    <data>/features.parquet   Gold-shaped windows (cg_batch.tools.pump_history)
    <data>/ground_truth.csv   event_id, symbol, exchange, quote, start_ts_us, has_trade_data

and counts their alerts on the newest live days of gold.symbol_features_1m. MLflow experiment and registered model
are both MODEL_NAME: one run per candidate under one parent run, alias `challenger` on the best. `champion` moves
only without --dry-run and when cg_ml.mllib.spec.decide() passes. The detector does not read this model.

    # laptop, no Spark and no MLflow (the Spark GBT is skipped):
    PYTHONPATH=batch/src;ml/src;libs/common/src;streaming/detector/src \
      python -m cg_batch.jobs.compare_pump_models --data <local dir> --local --out result.json
"""

import argparse
import csv
import hashlib
import json
import tempfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit

import pandas as pd

from cg_batch import pump_compare as pc

MODEL_NAME = "cg-pump-model-gold"
FILES = ("features.parquet", "ground_truth.csv")


class SparkGBT:
    """GBTClassifier with the parameters of the daily job (config mllib.gbt) behind fit / predict_proba."""

    def __init__(self, spark, params: dict):
        self.spark, self.params = spark, params

    def _frame(self, x: pd.DataFrame):
        return self.spark.createDataFrame(x.astype("float64").assign(row_id=range(len(x))))

    def fit(self, x: pd.DataFrame, y):
        from pyspark.ml import Pipeline
        from pyspark.ml.classification import GBTClassifier
        from pyspark.ml.feature import Imputer, VectorAssembler

        columns, filled = list(x.columns), [f"{c}__i" for c in x.columns]
        weight = float((len(y) - y.sum()) / y.sum())
        train = self._frame(x.assign(label=y, weight=[weight if v else 1.0 for v in y]))
        p = self.params
        self.pipeline = Pipeline(
            stages=[
                Imputer(inputCols=columns, outputCols=filled, strategy="median"),
                VectorAssembler(inputCols=filled, outputCol="features"),
                GBTClassifier(
                    labelCol="label",
                    weightCol="weight",
                    maxIter=int(p.get("max_iter", 50)),
                    maxDepth=int(p.get("max_depth", 4)),
                    stepSize=float(p.get("step_size", 0.1)),
                    seed=int(p.get("seed", 42)),
                ),
            ]
        ).fit(train)
        return self

    def predict_proba(self, x: pd.DataFrame):
        import numpy as np
        from pyspark.ml.functions import vector_to_array

        scored = self.pipeline.transform(self._frame(x))
        got = scored.select("row_id", vector_to_array("probability")[1].alias("p")).collect()
        p = np.empty(len(x))
        for r in got:
            p[r.row_id] = r.p
        return np.c_[1 - p, p]


def _s3(cfg: dict):
    import boto3
    from botocore.config import Config

    st = cfg["storage"]
    return boto3.client(
        "s3",
        endpoint_url=st["endpoint"],
        region_name=st.get("region"),
        aws_access_key_id=st["access_key"],
        aws_secret_access_key=st["secret_key"],
        config=Config(s3={"addressing_style": "path"}),
    )


def newest_snapshot(folders: dict[str, set[str]], as_of: date) -> str:
    """Newest folder named YYYY-MM-DD, not after as_of, that holds every file in FILES."""
    ready = []
    for name, files in folders.items():
        try:
            day = date.fromisoformat(name)
        except ValueError:
            continue
        if day <= as_of and set(FILES) <= files:
            ready.append(name)
    if not ready:
        raise FileNotFoundError(f"no snapshot folder YYYY-MM-DD <= {as_of} with {', '.join(FILES)}")
    return max(ready)


def resolve_snapshot(data: str, as_of: date, cfg: dict) -> str:
    """`data` ending in "/" is the parent of dated snapshots: use the newest one. Anything else is used as is.

    New labelled pumps arrive as a new folder <parent>/<YYYY-MM-DD>/ (cg_batch.tools.pump_history); the daily
    run then trains on it without a code or DAG change.
    """
    if not data.endswith("/"):
        return data
    url = urlsplit(data)
    folders: dict[str, set[str]] = {}
    if url.scheme in ("s3", "s3a"):
        prefix = url.path.lstrip("/")
        pages = _s3(cfg).get_paginator("list_objects_v2").paginate(Bucket=url.netloc, Prefix=prefix)
        for page in pages:
            for obj in page.get("Contents", []):
                parts = obj["Key"][len(prefix) :].split("/")
                if len(parts) == 2:
                    folders.setdefault(parts[0], set()).add(parts[1])
    else:
        for folder in Path(data).iterdir():
            if folder.is_dir():
                folders[folder.name] = {f.name for f in folder.iterdir()}
    return f"{data}{newest_snapshot(folders, as_of)}"


def fetch(data: str, target: Path, cfg: dict) -> dict[str, str]:
    """Copy FILES from s3a://bucket/prefix or a local folder; returns their SHA-256."""
    url, bodies = urlsplit(data), {}
    if url.scheme in ("s3", "s3a"):
        client = _s3(cfg)
        for name in FILES:
            key = f"{url.path.strip('/')}/{name}"
            bodies[name] = client.get_object(Bucket=url.netloc, Key=key)["Body"].read()
    else:
        bodies = {name: (Path(data) / name).read_bytes() for name in FILES}
    for name, body in bodies.items():
        (target / name).write_bytes(body)
    return {name: hashlib.sha256(body).hexdigest() for name, body in bodies.items()}


def live_rows(spark, cfg: dict, as_of: date, days: int) -> pd.DataFrame:
    """Newest live Gold windows of whole UTC days that have a volume baseline, ready for the models."""
    from pyspark.sql import functions as sf

    from cg_ml.training.dataset import prepare

    end = datetime(as_of.year, as_of.month, as_of.day, tzinfo=timezone.utc) + timedelta(days=1)
    hi = int(end.timestamp()) * 1_000_000
    gold = (
        spark.table(f"{cfg['iceberg']['catalog_name']}.gold.symbol_features_1m")
        .where((sf.col("source") == "live") & (sf.col("exchange") == "binance"))
        .where(sf.col("window_start_ts_us").between(hi - days * pc.DAY_US, hi - 1))
        .toPandas()
    )
    return prepare(gold, "binance") if len(gold) else gold


def live_check(models: dict, pool: dict, results: dict, rows: pd.DataFrame) -> dict:
    """Adds live_per_day to every result. Minutes without a baseline cannot be scored fairly and are left out."""
    known = rows["baseline_volume_usd"].notna() if len(rows) else pd.Series(dtype=bool)
    info = {"live_minutes": len(rows), "live_scored_minutes": int(known.sum()), "live_days": 0}
    if info["live_scored_minutes"]:
        x, scored = pc.features(rows)[known], rows[known]
        info["live_days"] = int((scored["window_start_ts_us"] // pc.DAY_US).nunique())
        for name, r in results.items():
            alerts = pc.live_alerts(models[name], pool[name], r["threshold"], scored, x)
            r["live_per_day"] = alerts / info["live_days"]
    return info


def gate(result: dict, live_days: int, plan) -> tuple[bool, list[str]]:
    """R5's promotion rules, fed with the test period of the winner."""
    from cg_ml.mllib import spec

    test = result["test"]
    return spec.decide(
        {
            "test_events": test["events"],
            "real_test_events": test["events"],
            "event_recall": test["recall"],
            "false_alerts_per_day": test["false_alerts_per_day"],
            "pr_auc": test["pr_auc"],
            "live_days": live_days,
            "live_unmatched_per_day": result.get("live_per_day", float("nan")),
        },
        None,
        plan,
    )


def log_model(model, dfs_tmpdir: str) -> str:
    """Log the fitted model in its own MLflow flavour, return the model URI."""
    import mlflow

    if isinstance(model, SparkGBT):
        import mlflow.spark

        return mlflow.spark.log_model(
            model.pipeline, artifact_path="model", dfs_tmpdir=dfs_tmpdir
        ).model_uri
    if hasattr(model, "get_booster"):
        import mlflow.xgboost

        return mlflow.xgboost.log_model(
            model.get_booster(), name="model", model_format="json"
        ).model_uri
    import mlflow.sklearn

    estimator = getattr(model, "pipeline", model)
    return mlflow.sklearn.log_model(
        estimator, name="model", serialization_format="cloudpickle"
    ).model_uri


def to_mlflow(out: dict, model, candidate, dfs_tmpdir: str, dry_run: bool) -> dict:
    """One nested run per candidate, then the best model. The same winner on the same data is not stored twice."""
    import mlflow
    from mlflow import MlflowClient

    mlflow.set_experiment(MODEL_NAME)
    client, best = MlflowClient(), out["best"]
    result = out["results"][best]
    with mlflow.start_run(run_name=f"compare-{out['as_of']}") as run:
        mlflow.log_params({"as_of": out["as_of"], "data": out["data"], "best": best})
        for name, r in out["results"].items():
            with mlflow.start_run(run_name=name, nested=True):
                mlflow.set_tags({"best": name == best})
                mlflow.log_param("threshold", r["threshold"])
                mlflow.log_metrics(
                    {f"{part}_{k}": float(v) for part in ("cv", "test") for k, v in r[part].items()}
                    | ({"live_per_day": r["live_per_day"]} if "live_per_day" in r else {})
                )
        mlflow.log_dict(out, "comparison.json")
        # The fields cg_batch.pump_model.PumpModel.load reads.
        decision = {
            "config": best,
            "features": list(candidate.features),
            "threshold": result["threshold"],
            "cooldown_minutes": pc.COOLDOWN_MINUTES,
        }
        mlflow.log_dict(decision, "decision.json")
        fingerprint = hashlib.sha256(
            json.dumps([out["sha256"], decision], sort_keys=True).encode()
        ).hexdigest()[:16]
        found = client.search_model_versions(f"name = '{MODEL_NAME}'")
        same = [v for v in found if v.tags.get("fingerprint") == fingerprint]
        if same:
            version = str(max(int(v.version) for v in same))
        else:
            uri = log_model(model, dfs_tmpdir)
            version = str(mlflow.register_model(uri, MODEL_NAME).version)
            for key, value in {
                "fingerprint": fingerprint,
                "candidate": best,
                "validation_status": "awaiting_review",
            }.items():
                client.set_model_version_tag(MODEL_NAME, version, key, value)
            t = result["test"]
            client.update_model_version(
                MODEL_NAME,
                version,
                description=f"{best}: {t['detected']}/{t['events']} later pumps, {t['false_alerts']} false alerts "
                f"({t['false_alerts_per_coin_day']:.2f} per coin-day) after a {pc.COOLDOWN_MINUTES}-min cooldown. "
                "Trained on small BTC-quoted coins only. Scored from Gold, not by the detector.",
            )
        client.set_registered_model_alias(MODEL_NAME, "challenger", version)
        promoted = out["gate"]["passed"] and not dry_run
        if promoted:
            client.set_registered_model_alias(MODEL_NAME, "champion", version)
        mlflow.set_tags(
            {
                "gate": "pass" if out["gate"]["passed"] else "fail",
                "gate_reasons": " | ".join(out["gate"]["reasons"]),
                "promoted": promoted,
                "model_version": version,
            }
        )
    return {
        "run_id": run.info.run_id,
        "version": version,
        "new_version": not same,
        "promoted": promoted,
    }


def main(argv: list[str] | None = None) -> int:
    from cg_ml.evaluation.events import select_events
    from cg_ml.mllib import spec
    from cg_ml.training.dataset import prepare, usd_symbols
    from cryptoguard_common.config import load_config

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "--data",
        required=True,
        help="s3a://bucket/prefix or a local folder; ending in / = its newest YYYY-MM-DD subfolder",
    )
    p.add_argument("--as-of", type=date.fromisoformat, help="last live day, default today (UTC)")
    p.add_argument("--dry-run", action="store_true", help="never move the champion alias")
    p.add_argument("--local", action="store_true", help="no Spark GBT, no live check, no MLflow")
    p.add_argument(
        "--mlflow-uri", help="with --local: register there, default is the job environment"
    )
    p.add_argument("--n-jobs", type=int, default=4)
    p.add_argument("--out", type=Path, help="also write the comparison to this JSON file")
    a = p.parse_args(argv)
    cfg = load_config()
    plan = spec.Plan.from_config(cfg)
    as_of = a.as_of or datetime.now(timezone.utc).date()
    a.data = resolve_snapshot(a.data, as_of, cfg)

    with tempfile.TemporaryDirectory() as tmp:
        sha = fetch(a.data, Path(tmp), cfg)
        gold = pd.read_parquet(Path(tmp) / FILES[0])
        coins = usd_symbols(prepare(gold, "binance"))
        # not cg_ml.training.train.load_event_set: it imports R3's detector, which this image does not have
        with (Path(tmp) / FILES[1]).open(newline="", encoding="utf-8-sig") as f:
            events = select_events(list(csv.DictReader(f)), coins).events
    benchmark = pc.Benchmark.build(gold, events)
    pool = pc.candidates(a.n_jobs)
    spark = None
    if not a.local:
        from cg_batch.spark_session import get_spark

        spark = get_spark("cg-compare-pump-models", cfg)
        spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")  # 700k rows each way
        pool["spark_gbt"] = pc.Candidate(
            pool["xgboost"].features, lambda _y: SparkGBT(spark, plan.gbt)
        )
    try:
        models, results = {}, {}
        for name, candidate in pool.items():
            models[name], results[name] = benchmark.run(candidate)
            print(f"{name}: {json.dumps(results[name])}", flush=True)
        live = live_rows(spark, cfg, as_of, plan.window_days) if spark else pd.DataFrame()
        info = live_check(models, pool, results, live)
        limit = plan.gate.get(
            "max_live_unmatched_per_day", plan.gate.get("max_false_alerts_per_day", float("inf"))
        )
        best = pc.choose(results, float(limit))
        passed, reasons = gate(results[best], info["live_days"], plan)
        out = {
            "as_of": as_of.isoformat(),
            "data": a.data,
            "sha256": sha,
            "events": len(benchmark.events),
            **info,
            "results": results,
            "best": best,
            "gate": {"passed": passed, "reasons": reasons},
        }
        if not a.local or a.mlflow_uri:
            import mlflow

            if a.mlflow_uri:
                mlflow.set_tracking_uri(a.mlflow_uri)
            tmp_dir = f"s3a://{cfg['storage']['bucket']}/tmp/ml/mlflow-dfs"
            out["mlflow"] = to_mlflow(out, models[best], pool[best], tmp_dir, a.dry_run)
        if a.out:
            a.out.write_text(json.dumps(out, indent=2), encoding="utf-8")
        print(json.dumps(out))
    finally:
        if spark:
            spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
