"""Time-ordered anomaly diagnostics for unlabelled collector windows."""

import json
import math

import numpy as np

from cg_ml.training import dataset as ds
from cg_ml.training import models
from cryptoguard_common.timeutil import us_to_iso


def live_split(rows, options):
    if rows.empty or not rows.source.eq("live").all():
        raise ValueError("live diagnostics require only verified live rows")
    times = sorted(rows.window_start_ts_us.unique())
    share = float(options["live_holdout_fraction"])
    if not 0 < share < 1 or len(times) < 2:
        raise ValueError("need distinct train and test minutes and a valid holdout fraction")
    cut = int(times[-math.ceil(len(times) * share)])
    train = rows.loc[rows.window_start_ts_us < cut]
    test = rows.loc[rows.window_start_ts_us >= cut]
    if len(train) < max(2, int(options["live_min_train_rows"])):
        raise ValueError("too few live training windows before holdout")
    x = ds.build_features(train)
    active = x.columns[x.nunique() > 1].tolist()
    if not active:
        raise ValueError("no varying live training features")
    return train, test, active


def run_live(rows, args, counts, options):
    from sklearn.ensemble import IsolationForest
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import make_pipeline

    train, test, active = live_split(rows, options)
    q = float(options["forest_threshold_quantile"])
    if not 0 < q < 1:
        raise ValueError("invalid forest_threshold_quantile")
    forest = make_pipeline(
        SimpleImputer(strategy="median"),
        IsolationForest(n_estimators=200, random_state=models.SEED, n_jobs=-1),
    )
    x = ds.build_features(train)[active]
    forest.fit(x)
    threshold = float(np.quantile(-forest.score_samples(x), q))
    scores = test[["symbol", "exchange", "window_start_ts_us", "source"]].copy()
    scores["utc"] = scores.window_start_ts_us.map(us_to_iso)
    scores["anomaly_score"] = -forest.score_samples(ds.build_features(test)[active])
    scores["flagged"] = scores.anomaly_score > threshold
    report = {
        "evaluation_mode": "live_anomaly_diagnostic",
        "algorithm": "IsolationForest",
        "run_id": args.run_id,
        "exchange": args.exchange,
        "source": "live",
        "input_counts": counts,
        "feature_columns": active,
        "excluded_features": [f for f in ds.FEATURE_COLUMNS if f not in active],
        "train_rows": len(train),
        "test_rows": len(test),
        "train_last_utc": us_to_iso(int(train.window_start_ts_us.max())),
        "test_first_utc": us_to_iso(int(test.window_start_ts_us.min())),
        "test_last_utc": us_to_iso(int(test.window_start_ts_us.max())),
        "threshold": threshold,
        "train_quantile": q,
        "flagged": int(scores.flagged.sum()),
        "labelled_events": 0,
        "conclusive": False,
        "promoted": False,
        "scope": "Unlabelled holdout. Flags are anomaly candidates only. Pump and false-positive metrics are unavailable.",
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    score_path = args.out.with_suffix(".scores.csv")
    scores.to_csv(score_path, index=False)
    if not args.no_mlflow:
        import mlflow
        import mlflow.sklearn

        from cryptoguard_common.config import load_config

        cfg = load_config()["mlflow"]
        mlflow.set_tracking_uri(cfg["tracking_uri"])
        mlflow.set_experiment(cfg["experiment"] + "-live-diagnostics")
        with mlflow.start_run(run_name=args.run_id) as run:
            report["mlflow_run_id"] = run.info.run_id
            mlflow.set_tags({"source": "live", "conclusive": False, "promoted": False})
            mlflow.log_metrics(
                {k: report[k] for k in ("train_rows", "test_rows", "threshold", "flagged")}
            )
            mlflow.log_dict(report, "training_report.json")
            mlflow.log_artifact(str(score_path))
            mlflow.sklearn.log_model(forest, "isolation_forest", serialization_format="cloudpickle")
    result = json.dumps(report, indent=2, allow_nan=False)
    args.out.write_text(result + "\n", encoding="utf-8")
    print(result)
