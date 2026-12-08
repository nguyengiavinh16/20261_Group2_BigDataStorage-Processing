"""One local SparkSession for all batch tests (a JVM cannot change its classpath once started).

With the Iceberg jars on disk (CG_SPARK__DRIVER_EXTRA_CLASSPATH, batch/README.md) it also gets an in-memory
Iceberg catalog `cg`; tests that need it use the `lakehouse` fixture and are skipped elsewhere (CI).
"""

import glob
import os
import shutil
import sys

import pytest

from cg_batch.ddl import default_ddl_path, split_statements
from cryptoguard_common.config import load_config
from cryptoguard_common.paths import repo_root


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    if not (os.environ.get("JAVA_HOME") or shutil.which("java")):
        pytest.skip("no Java for a local Spark session")
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ["PYTHONPATH"] = str(repo_root() / "batch" / "src")  # Python workers import cg_batch
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("cg-batch-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.session.timeZone", "UTC")
    )
    sp = load_config().get("spark", {})
    jars = str(sp.get("driver_extra_classpath") or "")
    if jars and glob.glob(jars.removesuffix("*") + "*iceberg-spark-runtime*.jar"):
        cat = "spark.sql.catalog.cg"
        builder = (
            builder.config("spark.driver.extraClassPath", jars)
            .config("spark.local.dir", str(sp.get("local_dir") or ""))
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config(cat, "org.apache.iceberg.spark.SparkCatalog")
            .config(f"{cat}.catalog-impl", "org.apache.iceberg.inmemory.InMemoryCatalog")
            .config(f"{cat}.io-impl", "org.apache.iceberg.inmemory.InMemoryFileIO")
            .config(f"{cat}.warehouse", "memory://warehouse")
        )
    session = builder.getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def lakehouse(spark):
    """`spark` with every table of iceberg_tables.sql, empty, in the in-memory catalog."""
    if spark.conf.get("spark.sql.catalog.cg", None) is None:
        pytest.skip("Iceberg jars not available locally")
    statements = split_statements(default_ddl_path().read_text("utf-8"))
    for stmt in statements:
        spark.sql(stmt)
    yield spark
    for ns in ("silver", "gold"):
        for t in spark.sql(f"SHOW TABLES IN cg.{ns}").collect():
            spark.sql(f"DROP TABLE cg.{ns}.{t['tableName']}")
