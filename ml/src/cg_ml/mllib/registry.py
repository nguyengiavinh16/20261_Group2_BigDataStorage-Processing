"""MLflow registry and pinned-version scoring. Only the DAG should write aliases."""

from dataclasses import asdict
from math import isfinite

from cg_ml.mllib import spec
from cg_ml.mllib.scoring import evaluate


def load_version(client, name, version, dfs_tmpdir):
    """Resolve the pipeline and KMeans metadata from the same immutable model version."""
    import mlflow.artifacts
    import mlflow.spark

    registered = client.get_model_version(name, str(version))
    bundle = mlflow.artifacts.load_dict(f"runs:/{registered.run_id}/kmeans.json")
    if bundle["kind"] != "gbt" or bundle["feature_sql"] != spec.FEATURE_SQL:
        raise ValueError("incompatible registered feature definition")
    model = mlflow.spark.load_model(f"models:/{name}/{version}", dfs_tmpdir=dfs_tmpdir)
    if model.stages[0].getInputCols() != bundle["features"]:
        raise ValueError("registered feature order mismatch")
    return model, bundle


def load_champion(name, dfs_tmpdir):
    """Load once per refresh on the driver, then pass model and bundle to score_gold."""
    from mlflow import MlflowClient

    client = MlflowClient()
    version = client.get_model_version_by_alias(name, "champion").version
    model, bundle = load_version(client, name, version, dfs_tmpdir)
    return version, model, bundle


def _champion(client, name):
    # Only a successful lookup with no alias means bootstrap. Registry errors must propagate.
    version = client.get_registered_model(name).aliases.get("champion")
    return str(version) if version is not None else None


def _finite(metrics):
    return {k: v for k, v in metrics.items() if isfinite(v)}


def log_to_mlflow(result, plan, as_of, dfs_tmpdir, dry_run):
    import mlflow
    import mlflow.spark
    import pyspark
    from mlflow import MlflowClient

    name = plan.model_name
    mlflow.set_experiment(name)
    client = MlflowClient()
    bundle = result["bundle"]
    with mlflow.start_run(run_name=f"mllib-{as_of.isoformat()}") as run:
        run_id = run.info.run_id
        mlflow.log_params(
            {
                "as_of": as_of.isoformat(),
                "features": ",".join(result["features"]),
                "window_days": plan.window_days,
                "holdout_days": plan.holdout_days,
                "threshold": plan.threshold,
                "cutoff_us": bundle["cutoff_us"],
                "normal_source": bundle["normal_source"],
                "kind": bundle["kind"],
                "dry_run": dry_run,
                **{f"gbt_{k}": v for k, v in plan.gbt.items()},
                **{f"kmeans_{k}": v for k, v in plan.kmeans.items()},
            }
        )
        mlflow.log_metrics(_finite(result["metrics"]))
        mlflow.log_dict(asdict(plan), "plan.json")
        mlflow.log_dict({"events": result["event_log"]}, "holdout.json")
        mlflow.log_dict(result["importance"], "importance.json")
        mlflow.log_dict(bundle, "kmeans.json")
        if "comparison" in result:
            mlflow.log_dict(result["comparison"], "comparison.json")
            mlflow.log_metrics(
                {
                    "comparison_" + key: value
                    for key, value in result["comparison"]["metrics"].items()
                    if value is not None and isfinite(value)
                }
            )
        mlflow.spark.log_model(
            result["model"],
            artifact_path="model",
            dfs_tmpdir=dfs_tmpdir,
            pip_requirements=[f"pyspark=={pyspark.__version__}"],
        )
        out = {"run_id": run_id, "version": None, "promoted": False, "reasons": []}
        if bundle["kind"] != "gbt":
            out["reasons"] = ["missing supervised class; KMeans diagnostics only"]
            mlflow.set_tags(
                {"gate": "skipped", "gate_reasons": out["reasons"][0], "promoted": False}
            )
            return out

        version = str(mlflow.register_model(f"runs:/{run_id}/model", name).version)
        out["version"] = version
        client.set_registered_model_alias(name, "challenger", version)
        previous = _champion(client, name)
        out["compared_version"] = previous
        champion = None
        if previous is not None:
            model, old = load_version(client, name, previous, dfs_tmpdir)
            if old["cutoff_us"] > bundle["cutoff_us"] or old["exchanges"] != bundle["exchanges"]:
                raise ValueError("champion trained beyond this holdout or exchange mismatch")
            champion = evaluate(model, result["test"], result["events"], plan, old)
            mlflow.log_metrics({"champion_" + k: v for k, v in _finite(champion).items()})
        passed, reasons = spec.decide(result["metrics"], champion, plan)
        if passed and not dry_run:
            if _champion(client, name) != previous:
                raise RuntimeError("champion changed during evaluation; retry comparison")
            client.set_registered_model_alias(name, "champion", version)
            out["promoted"] = True
        out["reasons"] = reasons
        mlflow.set_tags(
            {
                "gate": "pass" if passed else "fail",
                "gate_reasons": " | ".join(reasons),
                "compared_version": previous or "none",
                "promoted": out["promoted"],
            }
        )
        return out
