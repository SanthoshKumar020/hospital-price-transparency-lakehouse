"""End-to-end test: run the whole pipeline on the real sample data in a
temp directory and assert the Gold layer answers the business questions.

This is the test that proves the pipeline works — it runs Bronze, Silver
and Gold for both snapshots and checks row counts, SCD Type 2 history,
quarantine behaviour and mart contents.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

from pyspark.sql import functions as F

from hpt_lakehouse.bronze import run_bronze
from hpt_lakehouse.config import Settings
from hpt_lakehouse.gold import run_gold
from hpt_lakehouse.silver import run_silver
from hpt_lakehouse.spark import read_delta

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_pipeline_end_to_end(spark, tmp_path):
    # Copy the shipped sample data into an isolated project root.
    project = tmp_path / "project"
    shutil.copytree(PROJECT_ROOT / "data" / "raw", project / "data" / "raw")
    settings = Settings(mode="local", base_path=project)

    for snapshot in ("2026-10-01", "2026-12-01"):
        run_bronze(spark, settings, snapshot)
        silver = run_silver(spark, settings, snapshot)
        gold = run_gold(spark, settings, snapshot)
        assert gold["fact_price"] > 0
        assert gold["fact_encounter"] > 0
        assert gold["dim_hospital_current"] >= 10

    # SCD Type 2: H002 changed star rating in Dec -> two versions exist.
    dim_hospital = read_delta(spark, settings, "gold", "dim_hospital")
    h002 = dim_hospital.filter(F.col("hospital_id") == "H002").collect()
    assert len(h002) == 2
    # Both tracked attributes changed between snapshots (beds +24, rating ±1).
    assert len({r["beds"] for r in h002}) == 2
    assert len({r["star_rating"] for r in h002}) == 2
    assert sum(r["is_current"] for r in h002) == 1
    # H011 only exists from the December snapshot.
    h011 = dim_hospital.filter(F.col("hospital_id") == "H011").collect()
    assert len(h011) == 1
    assert str(h011[0]["valid_from"]) == "2026-12-01"

    # Quarantine caught the deliberately bad rows (4 MRF + 3 encounters per
    # snapshot, minus any that fail identically in both snapshots).
    quarantine = read_delta(spark, settings, "silver", "quarantine")
    assert quarantine.count() >= 10
    rules = {r["_quarantine_rule"] for r in quarantine.collect()}
    assert {
        "invalid_code",
        "negative_price",
        "negotiated_gt_gross",
        "no_usable_price",
        "bad_date",
        "unknown_hospital",
        "bad_amount",
    } <= rules

    # Marts answer the business questions.
    variation = read_delta(spark, settings, "gold", "mart_price_variation")
    assert variation.count() == 12  # one row per procedure
    mri = variation.filter(F.col("procedure_code") == "70553").collect()[0]
    assert mri["spread_ratio"] > 1.0  # same MRI, different prices

    changes = read_delta(spark, settings, "gold", "mart_price_changes")
    assert changes.count() > 0  # ~30% of prices moved between snapshots

    quality = read_delta(spark, settings, "gold", "mart_price_vs_quality")
    assert quality.count() == 11  # one row per hospital in the latest snapshot

    # DQ report: written by main.py, so build the equivalent here.
    report = {
        "snapshot_date": "2026-12-01",
        "silver": {stage: res["dq"] for stage, res in silver.items()},
    }
    report_path = project / "data" / "outputs" / "dq_report.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, default=str))
    assert report_path.exists()
    assert report["silver"]["prices"]["overall"] == "PASS"
