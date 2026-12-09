"""Spark session + Delta read/write helpers.

On Databricks a session already exists — reuse it. Locally, build one with
the Delta Lake extension (``delta-spark``). The rest of the pipeline only
ever calls :func:`get_spark`, :func:`read_delta` and :func:`write_delta`,
so the same code runs in both places.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from .config import Settings


def get_spark(settings: Settings) -> SparkSession:
    """Return a Spark session with Delta Lake enabled.

    Reuses the active session when one exists (Databricks notebooks, tests).
    Locally, Delta jars are resolved from Maven Central by ``delta-spark``
    — unless ``HPT_DELTA_JARS`` is set to a comma-separated list of local
    jar paths, in which case those are used directly (needed on networks
    where the JVM cannot reach Maven, e.g. a TLS-intercepting proxy; see
    ``scripts/download_delta_jars.sh``).
    """
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    # Force every Spark component (driver, block manager, shuffle) onto
    # loopback. Without this the executor binds the container's external IP
    # and shuffle fetches die with "Broken pipe" behind the sandbox proxy.
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "127.0.0.1")
    # PySpark defaults the worker python to bare `python3`, which is the
    # system interpreter without the project's packages. Point it at the
    # interpreter running this process (the venv) so any future Python
    # worker/UDF uses the right environment.
    if "PYSPARK_PYTHON" not in os.environ:
        os.environ["PYSPARK_PYTHON"] = sys.executable

    builder = (
        SparkSession.builder.appName(settings.app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        # Sandbox networking: bind the driver RPC to loopback, and keep
        # Spark's scratch files off the tiny /tmp tmpfs.
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config(
            "spark.local.dir",
            os.environ.get(
                "HPT_SPARK_TMP",
                str(Path.home() / "workspace" / ".build-cache" / "spark-tmp"),
            ),
        )
    )
    delta_jars = os.environ.get("HPT_DELTA_JARS", "").strip()
    if delta_jars:
        # Point the PySpark gateway JVM at the jars via --driver-class-path
        # (PYSPARK_SUBMIT_ARGS). This is the mechanism that actually works:
        # spark.jars fails on this sandbox's RPC jar transfer ("Too large
        # frame") and spark.driver.extraClassPath is ignored by the gateway
        # launcher. In local mode the executor shares the driver JVM, so the
        # driver classpath is all that is needed.
        if "PYSPARK_SUBMIT_ARGS" not in os.environ:
            classpath = delta_jars.replace(",", os.pathsep)
            os.environ["PYSPARK_SUBMIT_ARGS"] = (
                f"--driver-class-path {classpath} pyspark-shell"
            )
        return builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder).getOrCreate()


def write_delta(
    df: DataFrame,
    settings: Settings,
    layer: str,
    table: str,
    mode: str = "overwrite",
    partition_by: list[str] | None = None,
    merge_schema: bool = False,
    replace_where: str | None = None,
) -> str:
    """Write a DataFrame as a Delta table; returns its location.

    ``merge_schema`` allows an append to add new columns (used by the
    shared quarantine table, which collects rows from stages with
    different columns). ``replace_where`` (a predicate on partition
    columns) turns an overwrite into a partition-scoped replace, so a
    re-run for one snapshot never wipes other snapshots' data.
    """
    location = settings.table_location(layer, table)
    writer = df.write.format("delta").mode(mode)
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    if replace_where:
        writer = writer.option("replaceWhere", replace_where)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    if settings.mode == "databricks":
        writer.saveAsTable(location)
    else:
        writer.save(location)
    return location


def read_delta(
    spark: SparkSession, settings: Settings, layer: str, table: str
) -> DataFrame:
    """Read a Delta table written by :func:`write_delta`."""
    location = settings.table_location(layer, table)
    if settings.mode == "databricks":
        return spark.read.table(location)
    return spark.read.format("delta").load(location)


def table_exists(
    spark: SparkSession, settings: Settings, layer: str, table: str
) -> bool:
    """True if a Delta table already exists at its location."""
    if settings.mode == "databricks":
        return spark.catalog.tableExists(settings.table_location(layer, table))
    from pathlib import Path

    loc = Path(settings.table_location(layer, table))
    return (loc / "_delta_log").exists()
