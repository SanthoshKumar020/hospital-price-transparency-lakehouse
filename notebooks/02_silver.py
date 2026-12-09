# Databricks notebook source file
# 02 — Silver: clean, standardise, deduplicate, quarantine bad rows.
#
# Run as task 2 of the Lakeflow Job "hpt_mrf_pipeline", after 01_bronze.
# All logic lives in src/hpt_lakehouse/silver.py; this notebook only wires
# the snapshot parameter through. See notebooks/01_bronze.py for the
# REPO_ROOT setup note.

# COMMAND ----------

import sys

REPO_ROOT = "/Workspace/Users/me/hospital-price-transparency-lakehouse"  # <-- edit to your Git-folder path
for candidate in (REPO_ROOT, "/Workspace/hospital-price-transparency-lakehouse"):
    try:
        sys.path.insert(0, candidate + "/src")
        import hpt_lakehouse  # noqa: F401
        break
    except ImportError:
        sys.path.pop(0)

# COMMAND ----------

try:
    snapshot_date = dbutils.widgets.get("snapshot_date")  # noqa: F821
except Exception:
    snapshot_date = "2026-12-01"

# COMMAND ----------

from hpt_lakehouse.config import load_settings
from hpt_lakehouse.silver import run_silver
from hpt_lakehouse.spark import get_spark

settings = load_settings()
spark = get_spark(settings)
result = run_silver(spark, settings, snapshot_date)
for stage, res in result.items():
    dq = res["dq"]
    print(f"{stage}: clean={res['rows_clean']} quarantined={res.get('rows_quarantined', 0)} "
          f"dq={dq['overall']} ({dq['passed']}/{dq['total_checks']} checks)")
