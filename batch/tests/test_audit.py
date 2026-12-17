"""BAT-16 (Write-Audit-Publish), BAT-17 (maintenance, data-aware runs)."""

import re
from datetime import datetime, timezone

import pytest

from cg_batch import audit, quality
from cg_batch.jobs import bronze_to_silver_trades as job
from cg_batch.jobs import maintenance
from cg_batch.spark_io import merge_into, total_records
from cryptoguard_common.config import load_config

CFG = load_config("local", env={})
LIMITS = CFG["quality_gate"]
GOOD = {
    "rows_in": 1000,
    "rows_rejected": 10,
    "rows_valid": 990,
    "usd_missing": 0,
    "duplicate_ids": 0,
    "bad_values": 0,
    "main_rows": 500,
    "branch_rows": 1490,
}


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({}, None),
        ({"rows_in": 0, "rows_rejected": 0, "rows_valid": 0}, None),  # nothing new is not an error
        ({"duplicate_ids": 1}, "duplicate"),
        ({"bad_values": 3}, "NaN"),
        ({"branch_rows": 499}, "rows lost"),
        ({"rows_rejected": 11}, "11/1000 rows rejected"),
        ({"usd_missing": 50}, "without USD price"),
    ],
)
def test_failures(change, message):
    failed = audit.failures(GOOD | change, LIMITS)
    assert failed == [] if message is None else (len(failed) == 1 and message in failed[0])


def test_merge_metrics():
    report = [
        {"records_in": 5, "records_valid": 4, "usd_missing": 1, "rejected": {"PARSE_ERROR": 1}},
        {"records_in": 2, "records_valid": 2, "usd_missing": 0, "rejected": {}},
    ]
    measured = {"branch_rows": 6, "main_rows": 0, "duplicate_ids": 0, "bad_values": None}
    assert audit.merge_metrics(report, measured) == {
        "rows_in": 7,
        "rows_rejected": 1,
        "rows_valid": 6,
        "usd_missing": 1,
        "branch_rows": 6,
        "main_rows": 0,
        "duplicate_ids": 0,
        "bad_values": 0,
    }


def test_run_days():
    extras = [{"dates": ["2020-11-03", "2020-11-02"]}, {}, None, {"dates": ["2020-11-03"]}]
    assert quality.run_days(None, extras, "2026-12-04") == ["2020-11-02", "2020-11-03"]
    assert quality.run_days(["2026-01-01"], extras, "2026-12-04") == ["2026-01-01"]
    assert quality.run_days(None, [], "2026-12-04") == ["2026-12-04"]


def test_branch_is_invisible_until_published(lakehouse):
    spark, table, day = lakehouse, "cg.silver.trades", "2020-11-03"
    branch = job.audit_branch([day], ["GTOBTC"])
    assert re.fullmatch(r"audit_[0-9a-f]{10}", branch)
    assert branch == job.audit_branch([day], ["GTOBTC"]) != job.audit_branch([day], [])

    def rows(*trades):
        values = ", ".join(
            f"('{i}', 'binance', 'S', 'S', 'B', 'S', '{i}', {price}, 1.0D, 1.0D, 1.0D, 'buy', 1L, 1L,"
            f" TIMESTAMP'{day} 10:00:00', 'live')"
            for i, price in trades
        )
        return spark.sql(
            f"SELECT * FROM VALUES {values} AS v({', '.join(spark.table(table).columns)})"
        )

    def write(src):
        job.start_branch(spark, table, branch)
        n = merge_into(spark, table, src, "t.event_id = s.event_id", branch=branch)
        return n, job.audit_silver(spark, table, branch, [day])

    n, measured = write(rows((1, "1.0D"), (2, "double('NaN')"), (3, "0.0D")))
    assert n == 3 and measured == {
        "branch_rows": 3,
        "duplicate_ids": 0,
        "bad_values": 2,
        "main_rows": 0,
    }
    assert spark.table(table).count() == 0  # readers see nothing of the failed run
    good = rows((1, "1.0D"), (2, "2.0D"))
    n, measured = write(good)  # the retry replaces the branch
    assert n == 2 and (measured["branch_rows"], measured["bad_values"]) == (2, 0)
    assert job.publish_branch(spark, table, branch, good, "t.event_id = s.event_id") == 2
    assert spark.table(table).count() == total_records(spark, table) == 2
    assert [r["name"] for r in spark.table(f"{table}.refs").collect()] == ["main"]

    # the streaming job commits to main between write and publish: publish still works, nothing is lost
    late = rows((2, "2.0D"), (3, "3.0D"))
    write(late)
    merge_into(spark, table, rows((4, "4.0D")), "t.event_id = s.event_id")
    assert job.publish_branch(spark, table, branch, late, "t.event_id = s.event_id") == 1
    assert {r["event_id"] for r in spark.table(table).collect()} == {"1", "2", "3", "4"}


def test_maintenance_keeps_rows_and_compacts(lakehouse, monkeypatch):
    spark, table = lakehouse, "cg.gold.pump_cases"
    for i in range(6):  # one small file per commit, like a stream
        spark.sql(f"INSERT INTO {table} VALUES ('{i}', 'S', 'binance', {i}L, 'x', true, '')")
    conf = CFG["maintenance"] | {"snapshot_days": -1, "snapshots_min": 1}
    calls = maintenance.procedures(table, conf, now=datetime(2026, 12, 4, tzinfo=timezone.utc))
    assert len(calls) == 3 and "older_than => TIMESTAMP '2026-12-01 00:00:00'" in calls[2]
    dry = maintenance.procedures(table, conf, now=datetime.now(timezone.utc), dry_run=True)
    assert len(dry) == 1 and "dry_run => true" in dry[0]
    # the in-memory catalog has no file system to list: remove_orphan_files is checked on the cluster
    live = maintenance.procedures(
        table, conf, now=datetime.now(timezone.utc)
    )  # a fixed date expires nothing later
    monkeypatch.setattr(maintenance, "procedures", lambda *a, **k: live[:2])
    out = maintenance.maintain(spark, table, conf)
    assert (out["files_before"], out["files_after"], out["failed_rewrites"]) == (6, 1, 0)
    assert out["snapshots"] < 7 and spark.table(table).count() == 6
    assert "cg.silver.trades_quarantine" in maintenance.all_tables("cg")
