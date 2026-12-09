"""Bronze layer: raw ingestion, untouched + traceable.

- Every source file is read exactly as published, with ``_source_file``,
  ``snapshot_date`` and ``_ingested_at`` stamped on every row.
- Incremental by design: an ingest manifest (Delta table
  ``bronze_ingest_manifest``) records every file already loaded, so a re-run
  only picks up new files and a re-run after a partial failure is safe.
- Nothing is cleaned here — cleaning is Silver's job. Bronze is the audit
  trail: if Silver ever looks wrong, Bronze shows what actually arrived.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Settings
from .mrf_loader import load_mrf_file
from .spark import read_delta, table_exists, write_delta


def _list_files(
    settings: Settings, subpath: str, extensions: tuple[str, ...]
) -> list[str]:
    base = Path(settings.raw_location(subpath))
    if not base.exists():
        return []
    return sorted(
        str(p)
        for p in base.rglob("*")
        if p.is_file() and p.suffix.lower() in extensions
    )


def _already_ingested(spark: SparkSession, settings: Settings) -> set[tuple[str, str]]:
    """(source_file, snapshot_date) pairs already loaded.

    The key includes the snapshot date: the same filename (e.g.
    ``H001_mrf_tall.csv``) recurs in every snapshot, and keying on the
    filename alone would skip a whole snapshot as "already ingested".
    """
    if not table_exists(spark, settings, "bronze", "ingest_manifest"):
        return set()
    manifest = read_delta(spark, settings, "bronze", "ingest_manifest")
    return {
        (row.source_file, row.snapshot_date)
        for row in manifest.select("source_file", "snapshot_date").collect()
    }


def _record_manifest(
    spark: SparkSession, settings: Settings, entries: list[tuple[str, str, int]]
) -> None:
    """Append ``entries`` to the ingest manifest (a Delta table).

    The rows are built with a SQL VALUES clause — pure JVM, no Python
    worker — so this works even where PySpark's Python workers cannot run.
    """
    if not entries:
        return
    values = ", ".join(f"('{f}', '{s}', '{n}')" for f, s, n in entries)
    manifest = spark.sql(
        "SELECT * FROM (VALUES "
        + values
        + ") AS t(source_file, snapshot_date, rows_loaded)"
    )
    if table_exists(spark, settings, "bronze", "ingest_manifest"):
        existing = read_delta(spark, settings, "bronze", "ingest_manifest")
        manifest = existing.unionByName(manifest)
    write_delta(manifest, settings, "bronze", "ingest_manifest", mode="overwrite")


def ingest_mrf(spark: SparkSession, settings: Settings, snapshot_date: str) -> dict:
    """Load all MRF files for ``snapshot_date`` that are not yet ingested."""
    files = _list_files(settings, f"mrf/{snapshot_date}", (".csv", ".json"))
    done = _already_ingested(spark, settings)
    new_files = [f for f in files if (Path(f).name, snapshot_date) not in done]
    if not new_files:
        return {"files_seen": len(files), "files_loaded": 0, "rows_loaded": 0}

    frames = [load_mrf_file(spark, f, snapshot_date) for f in new_files]
    combined: DataFrame = frames[0]
    for frame in frames[1:]:
        combined = combined.unionByName(frame, allowMissingColumns=True)

    rows = combined.count()
    write_delta(
        combined,
        settings,
        "bronze",
        "mrf_raw",
        mode="append",
        partition_by=["snapshot_date"],
    )
    _record_manifest(
        spark, settings, [(Path(f).name, snapshot_date, 0) for f in new_files]
    )
    # Manifest rows carry the file name; row count is reported here, not stored.
    return {
        "files_seen": len(files),
        "files_loaded": len(new_files),
        "rows_loaded": rows,
    }


def ingest_csv_table(
    spark: SparkSession,
    settings: Settings,
    subpath: str,
    table: str,
    snapshot_date: str,
) -> dict:
    """Generic CSV ingestion (encounters, hospital quality) with metadata."""
    files = _list_files(settings, subpath, (".csv",))
    if not files:
        return {"files_seen": 0, "files_loaded": 0, "rows_loaded": 0}
    raw = spark.read.option("header", "true").option("inferSchema", "true").csv(files)
    stamped = (
        raw.withColumn("snapshot_date", F.lit(snapshot_date).cast("date"))
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
    )
    rows = stamped.count()
    write_delta(
        stamped,
        settings,
        "bronze",
        table,
        mode="append",
        partition_by=["snapshot_date"],
    )
    return {"files_seen": len(files), "files_loaded": len(files), "rows_loaded": rows}


def run_bronze(spark: SparkSession, settings: Settings, snapshot_date: str) -> dict:
    """Run the whole Bronze stage for one snapshot date."""
    result = {
        "mrf": ingest_mrf(spark, settings, snapshot_date),
        "encounters": ingest_csv_table(
            spark,
            settings,
            f"encounters/{snapshot_date}",
            "encounters_raw",
            snapshot_date,
        ),
        "hospital_quality": ingest_csv_table(
            spark,
            settings,
            f"quality/{snapshot_date}",
            "hospital_quality_raw",
            snapshot_date,
        ),
    }
    return result
