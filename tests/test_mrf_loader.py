"""Tests for the MRF loaders (tall CSV, wide CSV, JSON) and payer standardisation.

Test DataFrames are built with SQL VALUES clauses (pure JVM) rather than
``spark.createDataFrame`` from Python rows, so the suite runs even where
PySpark's Python workers cannot start.
"""

from __future__ import annotations

from hpt_lakehouse.mrf_loader import (
    CANONICAL_COLUMNS,
    load_mrf_file,
    normalize_json,
    normalize_tall,
    normalize_wide,
    standardize_payer,
)


def test_standardize_payer_aliases():
    assert standardize_payer("UHC") == "UnitedHealthcare"
    assert standardize_payer("United Healthcare") == "UnitedHealthcare"
    assert standardize_payer("bcbs") == "Blue Cross Blue Shield"
    assert standardize_payer("Aetna") == "Aetna"
    assert standardize_payer("  Some New Payer ") == "Some New Payer"
    assert standardize_payer(None) is None


def _tall_rows(spark):
    return spark.sql(
        "SELECT * FROM (VALUES "
        "('H001', 'Riverside', 'cpt', '70553', 'MRI brain', 'Aetna', 'PPO',"
        " '2400.00', '1500.00', '1800.00', 'outpatient', '2026-10-01')"
        ") AS t(hospital_id, hospital_name, code_type, code, description,"
        " payer, plan, gross_charge, cash_price, negotiated_rate, setting,"
        " effective_date)"
    )


def test_normalize_tall(spark):
    df = normalize_tall(_tall_rows(spark), "2026-10-01", "H001_mrf_tall.csv")
    assert df.columns == CANONICAL_COLUMNS
    row = df.collect()[0]
    assert row["code_type"] == "CPT"
    assert row["gross_charge"] == 2400.00
    assert row["negotiated_rate"] == 1800.00
    assert str(row["snapshot_date"]) == "2026-10-01"
    assert row["_source_file"] == "H001_mrf_tall.csv"


def test_normalize_wide_melts_payer_columns(spark):
    wide = spark.sql(
        "SELECT * FROM (VALUES "
        "('H006', 'Bayview', 'CPT', '70553', 'MRI brain', 2400.0, 1500.0,"
        " 'outpatient', '2026-10-01', 1800.0, 1100.0)"
        ") AS t(hospital_id, hospital_name, code_type, code, description,"
        " gross_charge, cash_price, setting, effective_date, Aetna, Medicare)"
    )
    df = normalize_wide(wide, "2026-10-01", "H006_mrf_wide.csv")
    assert df.count() == 2
    payers = sorted(r["payer"] for r in df.collect())
    assert payers == ["Aetna", "Medicare"]
    assert df.columns == CANONICAL_COLUMNS


def test_normalize_json_explodes_standard_charges(spark, tmp_path):
    doc = tmp_path / "H009_mrf.json"
    doc.write_text(
        '{"hospital_id": "H009", "hospital_name": "Long Island Care",'
        ' "standard_charges": ['
        '{"code_type": "CPT", "code": "70553", "description": "MRI brain",'
        ' "payer": "Aetna", "plan": "Standard", "gross_charge": 2400.0,'
        ' "cash_price": 1500.0, "negotiated_rate": 1800.0,'
        ' "setting": "outpatient", "effective_date": "2026-10-01"},'
        '{"code_type": "CPT", "code": "70553", "description": "MRI brain",'
        ' "payer": "Cigna", "plan": "HMO", "gross_charge": 2400.0,'
        ' "cash_price": 1500.0, "negotiated_rate": 1700.0,'
        ' "setting": "outpatient", "effective_date": "2026-10-01"}]}'
    )
    raw = spark.read.option("multiline", "true").json(str(doc))
    df = normalize_json(raw, "2026-10-01", "H009_mrf.json")
    assert df.count() == 2
    assert df.columns == CANONICAL_COLUMNS


def test_load_mrf_file_dispatches_by_shape(spark, tmp_path):
    tall = tmp_path / "H001_mrf_tall.csv"
    tall.write_text(
        "hospital_id,hospital_name,code_type,code,description,payer,plan,"
        "gross_charge,cash_price,negotiated_rate,setting,effective_date\n"
        "H001,Riverside,CPT,70553,MRI brain,Aetna,PPO,2400,1500,1800,outpatient,2026-10-01\n"
    )
    df = load_mrf_file(spark, str(tall), "2026-10-01")
    assert df.count() == 1
    assert df.collect()[0]["payer"] == "Aetna"
