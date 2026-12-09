"""Tests for SCD Type 2 merge and data-quality checks.

Test DataFrames are built with SQL VALUES clauses (pure JVM) rather than
``spark.createDataFrame`` from Python rows, so the suite runs even where
PySpark's Python workers cannot start.
"""

from __future__ import annotations

from hpt_lakehouse.dq import (
    check_not_null,
    check_range,
    check_unique,
    summarize,
)
from hpt_lakehouse.scd2 import scd2_merge


def _dim(spark, values_sql: str):
    return spark.sql(
        "SELECT hospital_id, hospital_name, beds, star_rating,"
        " CAST(valid_from AS DATE) AS valid_from,"
        " CAST(valid_to AS DATE) AS valid_to, is_current FROM (VALUES "
        + values_sql
        + ") AS t(hospital_id, hospital_name, beds, star_rating,"
        " valid_from, valid_to, is_current)"
    )


def test_scd2_first_load_marks_all_current(spark):
    new = spark.sql(
        "SELECT * FROM (VALUES ('H001', 'Riverside', 420, 4.0))"
        " AS t(hospital_id, hospital_name, beds, star_rating)"
    )
    merged = scd2_merge(
        None, new, ["hospital_id"], ["beds", "star_rating"], "2026-10-01"
    )
    rows = merged.collect()
    assert len(rows) == 1
    assert rows[0]["is_current"] == 1
    assert str(rows[0]["valid_from"]) == "2026-10-01"
    assert str(rows[0]["valid_to"]) == "9999-12-31"


def test_scd2_changed_row_closes_old_and_inserts_new(spark):
    existing = _dim(
        spark,
        "('H001', 'Riverside', 420, 4.0, '2026-10-01', '9999-12-31', 1),"
        "('H002', 'Lakeside', 310, 3.0, '2026-10-01', '9999-12-31', 1)",
    )
    new = spark.sql(
        "SELECT * FROM (VALUES "
        "('H001', 'Riverside', 420, 5.0),"
        "('H002', 'Lakeside', 310, 3.0),"
        "('H003', 'New Hospital', 150, 4.0)"
        ") AS t(hospital_id, hospital_name, beds, star_rating)"
    )
    merged = scd2_merge(
        existing, new, ["hospital_id"], ["beds", "star_rating"], "2026-12-01"
    )
    rows = {(r["hospital_id"], r["is_current"]): r for r in merged.collect()}
    assert len(rows) == 4  # H001 old + H001 new + H002 + H003
    assert rows[("H001", 0)]["star_rating"] == 4.0
    assert str(rows[("H001", 0)]["valid_to"]) == "2026-11-30"
    assert rows[("H001", 1)]["star_rating"] == 5.0
    assert str(rows[("H001", 1)]["valid_from"]) == "2026-12-01"
    assert rows[("H002", 1)]["star_rating"] == 3.0
    assert rows[("H003", 1)]["beds"] == 150


def test_dq_checks_detect_problems(spark):
    df = spark.sql(
        "SELECT * FROM (VALUES (1, 100.0), (2, NULL), (2, -5.0), (3, 50.0))"
        " AS t(id, amount)"
    )
    # NULL literal needs an explicit type for the range check's comparison.
    df = df.withColumn("amount", df["amount"].cast("double"))
    assert check_not_null(df, "amount")["rows_failed"] == 1
    assert check_unique(df, ["id"])["rows_failed"] == 1
    assert check_range(df, "amount", 0, 1000)["rows_failed"] == 1
    report = summarize([check_not_null(df, "amount"), check_unique(df, ["id"])])
    assert report["overall"] == "FAIL"
    assert report["failed"] == 2
