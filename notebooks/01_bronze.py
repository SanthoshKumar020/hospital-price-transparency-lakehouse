# Databricks notebook source file
# 01 — Bronze: ingest MRF + encounter + quality files for one snapshot.
#
# Run as task 1 of the Lakeflow Job "hpt_mrf_pipeline" on Databricks Free
# Edition (serverless compute, Python). The notebook is a thin wrapper: all
# logic lives in src/hpt_lakehouse/bronze.py so the same code runs locally
# with `python main.py`.
#
# Before running: import this repo as a Git folder in your workspace and set
# REPO_ROOT below to that folder (or leave the default — it tries the common
# locations first).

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
    snapshot_date = "2026-12-01"  # latest sample snapshot

# COMMAND ----------

from hpt_lakehouse.bronze import run_bronze
from hpt_lakehouse.config import load_settings
from hpt_lakehouse.spark import get_spark

settings = load_settings()
spark = get_spark(settings)
result = run_bronze(spark, settings, snapshot_date)
print(result)
