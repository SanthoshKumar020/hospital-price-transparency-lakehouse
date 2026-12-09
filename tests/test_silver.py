"""Silver-stage tests: quarantine rules, dedupe and hospital cleaning.

Test DataFrames are built with SQL VALUES clauses (pure JVM) rather than
``spark.createDataFrame`` from Python rows, so the suite runs even where
PySpark's Python workers cannot start.
"""

from __future__ import annotations

from hpt_lakehouse.silver import clean_hospitals, clean_prices
from hpt_lakehouse.spark import read_delta, write_delta

PRICE_COLS = (
    "hospital_id, hospital_name, code_type, code, description, payer, plan,"
    " gross_charge, cash_price, negotiated_rate, setting, effective_date,"
    " snapshot_date, _source_file, _ingested_at"
)


def _bronze_prices(spark, settings):
    df = spark.sql(
        "SELECT * FROM (VALUES "
        "('H001', 'Riverside', 'CPT', '70553', 'MRI brain', 'UHC', 'PPO',"
        " 2400.0, 1500.0, 1800.0, 'outpatient', '2026-10-01',"
        " CAST('2026-10-01' AS DATE), 't.csv',"
        " CAST('2026-10-02 00:00:00' AS TIMESTAMP)),"
        "('H001', 'Riverside', 'CPT', '70553', 'MRI brain', 'UHC', 'PPO',"
        " 2400.0, 1500.0, 1850.0, 'outpatient', '2026-10-01',"
        " CAST('2026-10-01' AS DATE), 't.csv',"
        " CAST('2026-10-03 00:00:00' AS TIMESTAMP)),"
        "('H001', 'Riverside', 'CPT', 'ABC12', 'Bad code', 'Aetna', 'PPO',"
        " 500.0, 300.0, 400.0, 'outpatient', '2026-10-01',"
        " CAST('2026-10-01' AS DATE), 't.csv',"
        " CAST('2026-10-02 00:00:00' AS TIMESTAMP)),"
        "('H001', 'Riverside', 'CPT', '74177', 'CT abdomen', 'Cigna', 'PPO',"
        " 1750.0, 1100.0, 1900.0, 'outpatient', '2026-10-01',"
        " CAST('2026-10-01' AS DATE), 't.csv',"
        " CAST('2026-10-02 00:00:00' AS TIMESTAMP)),"
        "('H001', 'Riverside', 'CPT', '85025', 'CBC', 'Aetna', 'PPO',"
        " 95.0, 60.0, -50.0, 'outpatient', '2026-10-01',"
        " CAST('2026-10-01' AS DATE), 't.csv',"
        " CAST('2026-10-02 00:00:00' AS TIMESTAMP))"
        f") AS t({PRICE_COLS})"
    )
    write_delta(df, settings, "bronze", "mrf_raw", mode="overwrite")


def test_clean_prices_quarantines_bad_rows_and_dedupes(spark, settings):
    _bronze_prices(spark, settings)
    result = clean_prices(spark, settings, "2026-10-01")
    assert result["rows_in"] == 5
    assert result["rows_clean"] == 1  # dedupe collapses the 2 good rows to 1
    assert result["rows_quarantined"] == 3

    clean = read_delta(spark, settings, "silver", "prices")
    row = clean.collect()[0]
    assert row["negotiated_rate"] == 1850.0  # latest ingested wins
    assert row["payer"] == "UnitedHealthcare"  # UHC standardised

    quarantine = read_delta(spark, settings, "silver", "quarantine")
    rules = sorted(r["_quarantine_rule"] for r in quarantine.collect())
    assert rules == ["invalid_code", "negative_price", "negotiated_gt_gross"]


def test_clean_hospitals_casts_and_dedupes(spark, settings):
    df = spark.sql(
        "SELECT * FROM (VALUES "
        "('H001', 'Riverside', 'Austin', 'TX', '420', '4', '4', '0.12',"
        " CAST('2026-10-01' AS DATE), 'q.csv',"
        " CAST('2026-10-02 00:00:00' AS TIMESTAMP)),"
        "('H001', 'Riverside', 'Austin', 'TX', '420', '4', '4', '0.12',"
        " CAST('2026-10-01' AS DATE), 'q.csv',"
        " CAST('2026-10-02 00:00:00' AS TIMESTAMP))"
        ") AS t(hospital_id, hospital_name, city, state, beds, star_rating,"
        " hcahps_stars, readmission_rate, snapshot_date, _source_file,"
        " _ingested_at)"
    )
    write_delta(df, settings, "bronze", "hospital_quality_raw", mode="overwrite")
    result = clean_hospitals(spark, settings, "2026-10-01")
    assert result["rows_in"] == 2
    assert result["rows_clean"] == 1
    clean = read_delta(spark, settings, "silver", "hospitals")
    assert clean.collect()[0]["beds"] == 420
