"""Keep every Iceberg table of iceberg_tables.sql small and fast to read (BAT-17). Config: `maintenance`.

    PYTHONPATH=batch/src python -m cg_batch.jobs.maintenance [--table silver.trades ...] [--dry-run]
    # cluster: DAG lakehouse_maintenance

The streaming job commits every minute: each commit leaves small Parquet files, a snapshot and a metadata file.
Per table: 1. rewrite_data_files (bin-pack small files), 2. expire_snapshots (history older than snapshot_days,
at least snapshots_min kept; audit branches past their RETAIN go too), 3. remove_orphan_files (files no
snapshot references, e.g. of a killed executor, older than orphan_days so that a running writer is safe),
4. cap the number of metadata files. The rows of a table never change.
"""

import argparse
import logging
import time
from datetime import datetime, timedelta, timezone

from cg_batch.ddl import created_object, default_ddl_path, split_statements, with_catalog
from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger, log_kv

log = get_logger("cg_batch.jobs.maintenance")


def all_tables(catalog: str) -> list[str]:
    objects = (
        created_object(with_catalog(s, catalog))
        for s in split_statements(default_ddl_path().read_text("utf-8"))
    )
    return [name for kind, name in objects if kind == "table"]


def procedures(table: str, conf: dict, *, now: datetime, dry_run: bool = False) -> list[str]:
    """The CALL statements for `<catalog>.<namespace>.<table>`; dry_run only lists the orphan files."""
    catalog, name = table.split(".", 1)

    def before(days) -> str:
        return f"TIMESTAMP '{now - timedelta(days=int(days)):%Y-%m-%d %H:%M:%S}'"

    orphans = (
        f"CALL {catalog}.system.remove_orphan_files(table => '{name}',"
        f" older_than => {before(conf['orphan_days'])}, dry_run => {str(dry_run).lower()})"
    )
    if dry_run:
        return [orphans]
    return [
        # partial progress: a file group that conflicts with a running MERGE is skipped, not fatal
        f"CALL {catalog}.system.rewrite_data_files(table => '{name}',"
        " options => map('partial-progress.enabled', 'true'))",
        f"CALL {catalog}.system.expire_snapshots(table => '{name}',"
        f" older_than => {before(conf['snapshot_days'])}, retain_last => {int(conf['snapshots_min'])})",
        orphans,
    ]


def cap_metadata(spark, table: str, versions: int) -> None:
    wanted = {
        "write.metadata.delete-after-commit.enabled": "true",
        "write.metadata.previous-versions-max": str(versions),
    }
    have = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    if any(have.get(k) != v for k, v in wanted.items()):
        props = ", ".join(f"'{k}' = '{v}'" for k, v in wanted.items())
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({props})")


def maintain(spark, table: str, conf: dict, *, dry_run: bool = False) -> dict:
    def files() -> int:
        return spark.table(f"{table}.files").count()

    out: dict = {"table": table, "files_before": files()}
    if not dry_run:
        cap_metadata(spark, table, int(conf["metadata_versions"]))
    now = datetime.now(timezone.utc)
    for call in procedures(table, conf, now=now, dry_run=dry_run):
        rows = spark.sql(call).collect()
        if "remove_orphan_files" in call:
            out["orphans"] = len(rows)
        elif "expire_snapshots" in call:
            out["expired_files"] = sum(rows[0])
        else:
            out["failed_rewrites"] = rows[0]["failed_data_files_count"]
    return out | {"files_after": files(), "snapshots": spark.table(f"{table}.snapshots").count()}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Compact and clean the Iceberg tables")
    parser.add_argument("--table", action="append", default=[], help="e.g. silver.trades")
    parser.add_argument("--dry-run", action="store_true", help="only count orphan files")
    args = parser.parse_args(argv)

    started = time.monotonic()
    cfg = load_config()
    catalog = cfg["iceberg"]["catalog_name"]
    tables = [f"{catalog}.{t}" for t in args.table] or all_tables(catalog)
    spark = get_spark("cg-maintenance", cfg)
    report = [maintain(spark, t, cfg["maintenance"], dry_run=args.dry_run) for t in tables]
    log_kv(
        log,
        logging.INFO,
        "tables maintained",
        job="maintenance",
        dry_run=args.dry_run,
        report=report,
        duration_s=round(time.monotonic() - started, 1),
    )
    spark.stop()


if __name__ == "__main__":
    main()
