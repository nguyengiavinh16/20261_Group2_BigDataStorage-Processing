"""MLflow adapter: pin the champion, recover complete artifacts and register candidates once."""

import json
from pathlib import Path

from cg_ml.scoring import MODEL_NAME, MlflowSource
from cg_ml.training import models
from cg_ml.training.train import log_to_mlflow


class ModelRegistry:
    def __init__(self, cfg):
        self.cfg = cfg
        self.source = MlflowSource(cfg["mlflow"]["tracking_uri"])
        self.client = self.source._client()

    def champion(self):
        return self.source.latest_version()

    def evaluate_champion(self, version, test):
        meta = self.client.get_model_version(MODEL_NAME, version)
        path = self.client.download_artifacts(meta.run_id, "training_report.json")
        report = json.loads(Path(path).read_text(encoding="utf-8"))
        for name in ("train", "val"):
            end = report.get("splits", {}).get(name, {}).get("end_ts_us")
            if end is None or end > int(test.rows.window_start_ts_us.min()):
                raise ValueError(
                    "champion training/validation range is unknown or overlaps the new test cohort"
                )
        scorer = self.source.load(version)
        if scorer.threshold is None:
            raise ValueError("champion threshold missing")
        scores = [s.probability for s in scorer.score_many(test.rows.to_dict("records"))]
        return models.event_metrics(models.to_alerts(test.rows, scores, scorer.threshold), test)

    def completed(self, key):
        experiment = self.client.get_experiment_by_name(self.cfg["mlflow"]["experiment"])
        if experiment is None:
            return None
        runs = self.client.search_runs(
            [experiment.experiment_id],
            filter_string=f"tags.retraining_run_key = '{key}' AND tags.retraining_artifacts_complete = 'true'",
            order_by=["attributes.start_time DESC"],
            max_results=1,
        )
        if not runs:
            return None
        run_id = runs[0].info.run_id
        path = self.client.download_artifacts(run_id, "training_report.json")
        with open(path, encoding="utf-8") as handle:
            return run_id, json.load(handle)

    def publish(self, key, report, xgb, forest):
        # No registration inside the logger: policy and lease must pass first.
        log_to_mlflow(
            report,
            xgb,
            forest,
            self.cfg,
            register=False,
            run_tags={
                "retraining_run_key": key,
                "snapshot_id": report["retraining"]["snapshot_id"],
            },
        )
        result = self.completed(key)
        if result is None:
            raise RuntimeError("MLflow did not confirm complete retraining artifacts")
        return result[0]

    def register_candidate(self, run_id, key):
        import mlflow

        mlflow.set_tracking_uri(self.cfg["mlflow"]["tracking_uri"])
        matches = self.client.search_model_versions(
            f"name = '{MODEL_NAME}' AND run_id = '{run_id}'"
        )
        version = (
            matches[0].version
            if matches
            else mlflow.register_model(f"runs:/{run_id}/model", MODEL_NAME).version
        )
        self.client.set_model_version_tag(
            MODEL_NAME, str(version), "validation_status", "awaiting_review"
        )
        self.client.set_model_version_tag(MODEL_NAME, str(version), "retraining_run_key", key)
        return str(version)
