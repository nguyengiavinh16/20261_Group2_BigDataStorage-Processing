"""compare_models picks the newest labelled-pump snapshot when --data ends in "/" (ml_retrain_daily default)."""

from datetime import date

import pytest

from cg_batch.jobs.compare_pump_models import FILES, newest_snapshot, resolve_snapshot

DAY = date(2026, 12, 26)


def test_newest_complete_dated_folder_not_after_as_of():
    folders = {
        "2026-12-25": set(FILES),
        "2026-12-26": set(FILES),
        "2026-12-27": set(FILES),  # after as_of: a rerun of an older day must not see it
        "2026-12-30": {FILES[0]},
        "latest": set(FILES),
    }
    assert newest_snapshot(folders, DAY) == "2026-12-26"
    assert newest_snapshot(folders, date(2026, 12, 25)) == "2026-12-25"


def test_no_snapshot_is_an_error():
    with pytest.raises(FileNotFoundError):
        newest_snapshot({"2026-12-20": {FILES[1]}}, DAY)


def test_explicit_folder_is_used_as_is(tmp_path):
    assert resolve_snapshot("s3a://cg-lake/tmp/ml/pump-history/2026-12-25", DAY, {}) == (
        "s3a://cg-lake/tmp/ml/pump-history/2026-12-25"
    )
    for name in ("2026-12-24", "2026-12-25"):
        (tmp_path / name).mkdir()
        for f in FILES:
            (tmp_path / name / f).write_text("x")
    (tmp_path / "2026-12-26").mkdir()  # being written, not complete yet
    assert resolve_snapshot(f"{tmp_path}/", DAY, {}) == f"{tmp_path}/2026-12-25"


def test_s3_parent_lists_one_level(monkeypatch):
    import cg_batch.jobs.compare_pump_models as job

    keys = [
        "tmp/ml/pump-history/2026-12-25/features.parquet",
        "tmp/ml/pump-history/2026-12-25/ground_truth.csv",
        "tmp/ml/pump-history/2026-12-26/features.parquet",
        "tmp/ml/pump-history/2026-12-26/ground_truth.csv",
        "tmp/ml/pump-history/2026-12-26/old/ground_truth.csv",
    ]

    class Client:
        def get_paginator(self, _name):
            return self

        def paginate(self, Bucket, Prefix):  # noqa: N803  boto3 names
            assert (Bucket, Prefix) == ("cg-lake", "tmp/ml/pump-history/")
            return [{"Contents": [{"Key": k} for k in keys]}]

    monkeypatch.setattr(job, "_s3", lambda cfg: Client())
    got = resolve_snapshot("s3a://cg-lake/tmp/ml/pump-history/", DAY, {})
    assert got == "s3a://cg-lake/tmp/ml/pump-history/2026-12-26"
