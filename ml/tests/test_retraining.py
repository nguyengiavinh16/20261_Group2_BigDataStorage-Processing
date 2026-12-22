"""MLS-08 automation: synthetic data only; no market downloads or production registry."""

import copy
import io
import json

import mongomock
import pandas as pd
import pytest

from cg_ml.retraining import pipeline
from cg_ml.retraining.policy import (
    candidate_gate,
    exclude_rejected_windows,
    purged_time_split,
    readiness,
)
from cg_ml.retraining.settings import configuration
from cg_ml.retraining.snapshot import build_snapshot, encoded, feature_records, verify_snapshot
from cg_ml.retraining.state import FileRuns, LeaseLostError, MongoRuns, RunBusyError
from cg_ml.retraining.storage import SnapshotStorage
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import iso_to_us, now_us

MINUTE = 60_000_000
DAY = 86_400_000_000
T0 = iso_to_us("2020-11-01T12:00:00Z")


@pytest.fixture
def cohort():
    rows, events, intervals = [], [], []
    for day in range(7):
        start = T0 + day * DAY
        for symbol in ("AAA-BTC", "BBB-BTC", "CCC-BTC"):
            events.append(
                dict(
                    event_id=f"{symbol}:binance:{start}",
                    symbol=symbol,
                    exchange="binance",
                    quote="BTC",
                    start_ts_us=str(start),
                    has_trade_data="true",
                )
            )
            intervals.append(
                dict(
                    symbol=symbol,
                    exchange="binance",
                    from_ts_us=start - 35 * MINUTE,
                    to_ts_us=start + 45 * MINUTE,
                )
            )
            for minute in range(-35, 45):
                pump = 0 <= minute <= 2
                ts = start + minute * MINUTE
                row = dict(
                    schema_version="1.0",
                    symbol=symbol,
                    exchange="binance",
                    window_seconds=60,
                    window_start_ts_us=ts,
                    window_end_ts_us=ts + MINUTE,
                    computed_at_ts_us=ts + MINUTE,
                    is_complete=True,
                    trade_count=500 if pump else 10,
                    volume_base=10.0,
                    volume_usd=10000.0 if pump else 10.0,
                    baseline_volume_usd=10.0,
                    volume_z=30.0 if pump else 0.0,
                    price_change_pct=20.0 if pump else 0.0,
                    taker_buy_ratio=0.9 if pump else 0.5,
                    open=1.0,
                    high=1.2 if pump else 1.0,
                    low=1.0,
                    close=1.2 if pump else 1.0,
                    vwap=1.1 if pump else 1.0,
                )
                validate(row, "symbol_features_1m.v1")
                rows.append(row)
    coverage = {
        "source": "synthetic-reviewed-fixture",
        "labels_as_of_ts_us": T0 + 8 * DAY,
        "intervals": intervals,
    }
    return feature_records(pd.DataFrame(rows)), events, coverage


def snapshot_path(tmp_path, cohort, cfg, revision="gold-fixture-1"):
    manifest, payloads = build_snapshot(*cohort, revision, cfg)
    folder = tmp_path / manifest["snapshot_id"]
    folder.mkdir(exist_ok=True)
    for name, body in payloads.items():
        (folder / name).write_bytes(body)
    (folder / "manifest.json").write_bytes(encoded(manifest))
    return str(folder / "manifest.json"), manifest, payloads


def test_snapshot_freezes_only_reviewed_windows_and_detects_mutation(tmp_path, cohort):
    cfg = configuration()
    rows, events, coverage = cohort
    extra = rows[-1] | {
        "window_start_ts_us": T0 + 10 * DAY,
        "window_end_ts_us": T0 + 10 * DAY + MINUTE,
    }
    uri, manifest, payloads = snapshot_path(tmp_path, (rows + [extra], events, coverage), cfg)
    frame, selected, _ = verify_snapshot(manifest, payloads, cfg)
    assert len(frame) == len(rows) and len(selected) == 21
    assert manifest["excluded_unreviewed_rows"] == 1
    assert SnapshotStorage(cfg).load(uri)[0] == manifest
    corrupted = payloads | {"events.csv": payloads["events.csv"] + b"corruption"}
    with pytest.raises(ValueError, match="content mismatch"):
        verify_snapshot(manifest, corrupted, cfg)
    changed, _ = build_snapshot(rows, events, coverage, "new-gold-revision", cfg)
    assert (
        changed["cohort_id"] == manifest["cohort_id"]
    )  # same training data never retrains just for a new source revision
    assert changed["snapshot_id"] != manifest["snapshot_id"]
    recomputed = [row | {"computed_at_ts_us": row["computed_at_ts_us"] + DAY} for row in rows]
    refreshed, _ = build_snapshot(recomputed, events, coverage, "recomputed-gold", cfg)
    assert refreshed["cohort_id"] == manifest["cohort_id"]


def test_snapshot_requires_reviewed_coverage_and_respects_budget(cohort):
    cfg = configuration()
    rows, events, coverage = cohort
    with pytest.raises(ValueError, match="source and reviewed"):
        build_snapshot(rows, events, {"labels_as_of_ts_us": T0, "intervals": []}, "rev", cfg)
    bad = copy.deepcopy(coverage)
    bad["intervals"][0]["to_ts_us"] = T0 + 2 * MINUTE
    with pytest.raises(ValueError, match="cuts the matching window"):
        build_snapshot(rows, events, bad, "rev", cfg)
    cfg["data_budget"]["max_days_history"] = 2
    with pytest.raises(ValueError, match="data_budget"):
        build_snapshot(rows, events, coverage, "rev", cfg)


def test_readiness_rejects_unlabelled_data_missing_baselines_and_small_cohorts(cohort):
    rows, events, _ = cohort
    cfg = configuration()["retraining"]
    frame = pd.DataFrame(rows)
    reasons, _, _ = readiness(frame, [], cfg)
    assert "too_few_event_days" in reasons
    assert "baseline_coverage" in readiness(frame.assign(volume_z=float("nan")), events, cfg)[0]
    assert "too_few_event_days" in readiness(frame.iloc[:240], events, cfg)[0]
    reasons, event_set, splits = readiness(frame, events, cfg)
    assert not reasons and len(event_set.events) == 21 and len(splits["test"].events) == 6
    purged = purged_time_split(frame, event_set.events)
    assert (
        purged["train"].rows.window_end_ts_us.max() <= purged["val"].rows.window_start_ts_us.min()
    )
    assert purged["val"].rows.window_end_ts_us.max() <= purged["test"].rows.window_start_ts_us.min()


def test_policy_rejects_regression_even_when_absolute_floors_pass():
    options = configuration()["retraining"]
    report = {
        "conclusive": True,
        "splits": {"test": {"events": list(range(6))}},
        "results": {"xgboost": {"recall": 0.7, "precision": 0.8, "false_alerts_per_day": 0.1}},
    }
    baseline = {"recall": 0.8, "precision": 0.8, "false_alerts_per_day": 0.1}
    gate = candidate_gate(report, baseline, options)
    assert not gate["passed"] and gate["reasons"] == ["regressed_recall"]
    assert candidate_gate(report, None, options)["passed"]


def test_rejected_pump_windows_are_not_relabelled_as_normal(cohort):
    rows, events, _ = cohort
    events = copy.deepcopy(events)
    events[-1]["has_trade_data"] = "false"
    frame = pd.DataFrame(rows)
    _, selected, _ = readiness(frame, events, configuration()["retraining"])
    filtered = exclude_rejected_windows(frame, events, selected)
    rejected = events[-1]
    ts = int(rejected["start_ts_us"])
    assert not (
        (filtered.symbol == rejected["symbol"])
        & filtered.window_start_ts_us.between(ts - 10 * MINUTE, ts + 30 * MINUTE)
    ).any()
    assert len(filtered) < len(frame)


def test_mongo_lease_prevents_overlap_and_stale_owner_cannot_publish():
    db = mongomock.MongoClient().test
    runs = MongoRuns(db, configuration()["retraining"])
    with runs.lock() as first:
        with pytest.raises(RunBusyError), runs.lock():
            pass
        db.retraining_locks.update_one({}, {"$set": {"expires_at_ts_us": now_us() - 1}})
        with runs.lock() as second:
            with pytest.raises(LeaseLostError):
                first.check()
            second.check()
    assert db.retraining_locks.count_documents({}) == 0


class FakeRegistry:
    def __init__(self, crash=False):
        self.artifacts, self.versions = {}, {}
        self.publishes, self.crash = 0, crash

    def champion(self):
        return None

    def completed(self, key):
        return self.artifacts.get(key)

    def publish(self, key, report, xgb, forest):
        self.publishes += 1
        self.artifacts[key] = ("mlflow-fixture", report)
        return "mlflow-fixture"

    def register_candidate(self, run_id, key):
        self.versions.setdefault(key, "1")
        if self.crash:
            self.crash = False
            raise RuntimeError("simulated crash after version registration")
        return self.versions[key]


def test_pipeline_skips_insufficient_data_without_fitting(tmp_path, cohort, monkeypatch):
    cfg = configuration()
    rows, events, coverage = cohort
    uri, _, _ = snapshot_path(tmp_path, (rows[:240], events, coverage), cfg)
    monkeypatch.setattr(
        pipeline, "train_models", lambda *a, **k: pytest.fail("must skip before training")
    )
    result = pipeline.execute(
        uri, cfg, FileRuns(tmp_path / "state"), SnapshotStorage(cfg), offline=True
    )
    assert result["status"] == "SKIPPED" and "too_few_event_days" in result["reasons"]


def test_complete_retraining_recovers_after_registration_and_deduplicates_new_source_revision(
    tmp_path, cohort, monkeypatch
):
    pytest.importorskip("xgboost")
    pytest.importorskip("mlflow")
    cfg = configuration()
    uri, manifest, _ = snapshot_path(tmp_path, cohort, cfg)
    runs = MongoRuns(mongomock.MongoClient().test, cfg["retraining"])
    registry = FakeRegistry(crash=True)
    original, fits = pipeline.train_models, []

    def fit(*args, **kwargs):
        fits.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(pipeline, "train_models", fit)
    with pytest.raises(RuntimeError, match="simulated crash"):
        pipeline.execute(uri, cfg, runs, SnapshotStorage(cfg), registry)
    result = pipeline.execute(uri, cfg, runs, SnapshotStorage(cfg), registry)
    assert result["status"] == "AWAITING_REVIEW"
    assert result["report"]["retraining"]["offline_online_parity"] is True
    assert result["report"]["retraining"]["auto_promote"] is False
    assert result["report"]["splits"]["test"]["events"]
    assert len(fits) == registry.publishes == len(registry.versions) == 1
    uri2, _, _ = snapshot_path(tmp_path, cohort, cfg, revision="next-crawl")
    again = pipeline.execute(uri2, cfg, runs, SnapshotStorage(cfg), registry)
    assert again["deduplicated"] is True and len(fits) == 1
    assert again["snapshot_id"] == manifest["snapshot_id"]


def test_minio_adapter_publishes_pointer_last_and_reads_exact_snapshot(cohort):
    cfg = configuration()
    manifest, payloads = build_snapshot(*cohort, "rev", cfg)

    class Objects:
        def __init__(self):
            self.objects, self.keys = {}, []

        def put_object(self, **kwargs):
            self.keys.append(kwargs["Key"])
            self.objects[(kwargs["Bucket"], kwargs["Key"])] = kwargs["Body"]

        def get_object(self, **kwargs):
            return {"Body": io.BytesIO(self.objects[(kwargs["Bucket"], kwargs["Key"])])}

    objects = Objects()
    storage = SnapshotStorage(cfg, objects)
    uri = storage.publish(manifest, payloads)
    assert objects.keys[-1].endswith("/latest.json")
    assert storage.latest() == uri
    assert storage.load(uri)[0]["cohort_id"] == manifest["cohort_id"]
    with pytest.raises(ValueError, match="configured MinIO"):
        storage.load("s3://other-bucket/manifest.json")


def test_model_registry_creates_one_real_mlflow_candidate_and_keeps_champion_unset(
    tmp_path, cohort, monkeypatch
):
    pytest.importorskip("xgboost")
    pytest.importorskip("mlflow")
    from cg_ml.retraining.registry import ModelRegistry

    cfg = configuration()
    cfg["mlflow"] = {
        "tracking_uri": f"sqlite:///{tmp_path}/mlflow.db",
        "experiment": "retraining-fixture",
    }
    monkeypatch.chdir(tmp_path)  # MLflow's default artifact directory must remain in the fixture.
    uri, _, _ = snapshot_path(tmp_path, cohort, cfg)
    registry = ModelRegistry(cfg)
    result = pipeline.execute(
        uri, cfg, FileRuns(tmp_path / "state"), SnapshotStorage(cfg), registry
    )
    assert result["status"] == "AWAITING_REVIEW"
    assert registry.champion() is None
    key = result["_id"]
    assert registry.register_candidate(result["mlflow_run_id"], key) == result["candidate_version"]
    info = registry.client.get_model_version("cg-pump-model", result["candidate_version"])
    assert info.tags["validation_status"] == "awaiting_review"
    assert registry.completed(key)[1]["retraining"]["snapshot_id"] == result["snapshot_id"]
    from cg_ml.retraining.release import release

    test = readiness(pd.DataFrame(cohort[0]), cohort[1], cfg["retraining"])[2]["test"]
    metrics = registry.evaluate_champion(result["candidate_version"], test)
    assert metrics["recall"] == result["report"]["results"]["xgboost"]["recall"]
    released = release(key, FileRuns(tmp_path / "state"), registry)
    assert released["status"] == "PROMOTED"
    assert registry.champion() == result["candidate_version"]
    # Alias update succeeded but the process died before persisting the release outcome.
    FileRuns(tmp_path / "state").save(key, {"status": "AWAITING_REVIEW"})
    assert release(key, FileRuns(tmp_path / "state"), registry)["status"] == "PROMOTED"


def test_unknown_champion_training_dates_block_comparison(tmp_path):
    from types import SimpleNamespace

    from cg_ml.retraining.registry import ModelRegistry
    from cg_ml.training.dataset import Split

    path = tmp_path / "training_report.json"
    path.write_text(json.dumps({"splits": {"train": {}, "val": {}}}))
    registry = ModelRegistry.__new__(ModelRegistry)
    registry.client = SimpleNamespace(
        get_model_version=lambda *a: SimpleNamespace(run_id="old"),
        download_artifacts=lambda *a: str(path),
    )
    with pytest.raises(ValueError, match="unknown or overlaps"):
        registry.evaluate_champion(
            "1", Split("test", pd.DataFrame({"window_start_ts_us": [T0]}), [])
        )


def test_bad_snapshot_is_quarantined_and_not_trained(tmp_path, monkeypatch):
    cfg = configuration()
    runs = FileRuns(tmp_path / "state")
    monkeypatch.setattr(
        pipeline,
        "train_models",
        lambda *a, **k: pytest.fail("invalid inputs must not reach training"),
    )
    with pytest.raises(FileNotFoundError):
        pipeline.execute(
            str(tmp_path / "missing.json"), cfg, runs, SnapshotStorage(cfg), offline=True
        )
    row = json.loads(next((tmp_path / "state").glob("*.json")).read_text())
    assert row["status"] == "FAILED" and row["quarantined"] is True
    assert row["failed_phase"] == "snapshot_validation"


def test_release_refuses_a_candidate_evaluated_against_a_different_champion(tmp_path):
    from types import SimpleNamespace

    from cg_ml.retraining.release import release

    runs = FileRuns(tmp_path / "state")
    runs.save(
        "key",
        {
            "status": "AWAITING_REVIEW",
            "candidate_version": "2",
            "base_version": "1",
            "decision": {"passed": True},
        },
    )
    registry = SimpleNamespace(champion=lambda: "3")
    with pytest.raises(ValueError, match="champion changed"):
        release("key", runs, registry)


def test_job_rendering_is_local_bounded_and_uses_only_secret_references():
    from cg_ml.retraining.orchestration import job_manifest

    cfg = configuration()
    uri = "s3://cg-lake/tmp/ml/retraining/snapshots/fixture/manifest.json"
    job = job_manifest(cfg, uri)
    assert job["kind"] == "Job" and job["metadata"]["namespace"] == cfg["retraining"]["namespace"]
    assert job == job_manifest(cfg, uri)
    pod = job["spec"]["template"]["spec"]
    assert pod["activeDeadlineSeconds"] == cfg["retraining"]["job_deadline_seconds"]
    container = pod["containers"][0]
    assert container["args"] == ["--snapshot", uri]
    assert container["resources"]["limits"]["memory"] == cfg["retraining"]["memory_limit"]
    assert container["envFrom"][-1] == {"secretRef": {"name": cfg["retraining"]["storage_secret"]}}


def test_airflow_adapter_imports_without_heavy_ml_or_airflow_dependencies():
    import os
    import subprocess
    import sys

    from cryptoguard_common.paths import repo_root

    root = repo_root()
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; import cg_ml.retraining.airflow_adapter; assert not any(n in sys.modules for n in ['pandas','xgboost','airflow'])",
        ],
        env={**os.environ, "PYTHONPATH": f"{root}/ml/src:{root}/libs/common/src"},
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr


def test_minio_client_uses_s3_service_api_with_configured_endpoint_and_bounded_reads():
    from botocore.response import StreamingBody
    from botocore.stub import Stubber

    pytest.importorskip("boto3")
    cfg = configuration()
    cfg["storage"].update(access_key="test", secret_key="test")
    storage = SnapshotStorage(cfg)
    key = cfg["retraining"]["export_prefix"] + "/fixture/events.csv"
    with Stubber(storage.client) as stub:
        stub.add_response(
            "get_object",
            {"Body": StreamingBody(io.BytesIO(b"fixture"), 7)},
            {"Bucket": cfg["storage"]["bucket"], "Key": key},
        )
        assert storage.read_source(f"s3://{cfg['storage']['bucket']}/{key}") == b"fixture"
        stub.assert_no_pending_responses()
