"""Apply Iceberg DDL statements from batch/ddl/iceberg_tables.sql (BAT-02)."""

from __future__ import annotations

from pathlib import Path

from cg_batch.spark_session import get_spark
from cryptoguard_common.config import load_config
from cryptoguard_common.paths import repo_root


def load_ddl_statements(sql_path: Path | None = None) -> list[str]:
    path = sql_path or (repo_root() / "batch" / "ddl" / "iceberg_tables.sql")
    lines = [
        line for line in path.read_text(encoding="utf-8").splitlines() if not line.lstrip().startswith("--")
    ]
    raw = "\n".join(lines)
    return [stmt.strip() for stmt in raw.split(";") if stmt.strip()]


def main() -> None:
    cfg = load_config()
    spark = get_spark("cg-apply-ddl", cfg)
    for stmt in load_ddl_statements():
        spark.sql(stmt)


if __name__ == "__main__":
    main()
