# Databricks notebook source file
# 03 — Gold: star schema (SCD Type 2 hospital dimension) + business marts.
#
# Run as task 3 of the Lakeflow Job "hpt_mrf_pipeline", after 02_silver.
# All logic lives in src/hpt_lakehouse/gold.py; this notebook only wires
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
from hpt_lakehouse.gold import run_gold
from hpt_lakehouse.spark import get_spark

settings = load_settings()
spark = get_spark(settings)
result = run_gold(spark, settings, snapshot_date)
print(result)

# COMMAND ----------

# Sample output: how much does the same MRI cost across hospitals?
spark.sql("""
    SELECT procedure_code, description, n_hospitals,
           min_price, median_price, max_price, spread_ratio
    FROM workspace.default.gold_mart_price_variation
    ORDER BY spread_ratio DESC
""").show(truncate=False)
