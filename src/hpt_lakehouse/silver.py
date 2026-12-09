"""Silver layer: cleaned, typed, deduplicated, quality-checked.

Rules enforced here (violations go to ``silver_quarantine`` with the rule
name attached — they never reach Gold silently):
- CPT/HCPCS code must match ``^[0-9]{5}$`` or ``^[A-Z][0-9]{4}$``.
- No negative prices; negotiated rate must not exceed the gross charge.
- A price row needs at least one usable price (negotiated or cash).
- Payer names are standardised (``UHC`` / ``United Healthcare`` ->
  ``UnitedHealthcare``) so the same payer does not split in Gold.
- Exact duplicates on (hospital, code, payer, plan, snapshot) are collapsed,
  keeping the most recently ingested row.
- Encounters must reference a known hospital and a parseable date.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.sql.window import Window

from .config import Settings
from .dq import check_not_null, check_range, check_unique, summarize
from .mrf_loader import PAYER_ALIASES
from .spark import read_delta, write_delta

CODE_PATTERN = r"^([0-9]{5}|[A-Z][0-9]{4})$"


def standardize_payer_expr() -> F.Column:
    """Payer standardisation as a native Spark expression (no Python UDF).

    Maps known free-text variants (``UHC``, ``United Healthcare``) to one
    canonical name via a lookup map; anything unknown falls back to
    title-cased trimmed text — the same rule as ``mrf_loader.standardize_payer``.
    Native expressions keep the whole pipeline on the JVM, so it runs
    anywhere Spark runs, including sandboxes where Python workers cannot.
    """
    mapping = F.create_map(
        *[lit for kv in PAYER_ALIASES.items() for lit in (F.lit(kv[0]), F.lit(kv[1]))]
    )
    squashed = F.regexp_replace(F.trim(F.col("payer")), "\\s+", " ")
    return F.coalesce(mapping[F.lower(squashed)], F.initcap(squashed))


def _quarantine_rule_column(df: DataFrame) -> DataFrame:
    """Attach ``_quarantine_rule`` naming the first failed rule (else null)."""
    return df.withColumn(
        "_quarantine_rule",
        F.when(
            F.col("code").isNull() | ~F.col("code").rlike(CODE_PATTERN),
            F.lit("invalid_code"),
        )
        .when(
            (F.col("gross_charge") < 0)
            | (F.col("cash_price") < 0)
            | (F.col("negotiated_rate") < 0),
            F.lit("negative_price"),
        )
        .when(
            F.col("negotiated_rate").isNotNull()
            & F.col("gross_charge").isNotNull()
            & (F.col("negotiated_rate") > F.col("gross_charge")),
            F.lit("negotiated_gt_gross"),
        )
        .when(
            F.col("negotiated_rate").isNull() & F.col("cash_price").isNull(),
            F.lit("no_usable_price"),
        )
        .otherwise(F.lit(None).cast(StringType())),
    )


def clean_prices(spark: SparkSession, settings: Settings, snapshot_date: str) -> dict:
    bronze = read_delta(spark, settings, "bronze", "mrf_raw").filter(
        F.col("snapshot_date") == F.lit(snapshot_date).cast("date")
    )
    cleaned = (
        bronze.withColumn("payer", standardize_payer_expr())
        .withColumn("code", F.upper(F.trim(F.col("code"))))
        .withColumn("hospital_id", F.trim(F.col("hospital_id")))
    )
    flagged = _quarantine_rule_column(cleaned)
    quarantine = flagged.filter(F.col("_quarantine_rule").isNotNull())
    good = flagged.filter(F.col("_quarantine_rule").isNull()).drop("_quarantine_rule")

    window = Window.partitionBy(
        "hospital_id", "code", "payer", "plan", "snapshot_date"
    ).orderBy(F.col("_ingested_at").desc())
    deduped = (
        good.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    write_delta(
        deduped,
        settings,
        "silver",
        "prices",
        mode="overwrite",
        partition_by=["snapshot_date"],
        replace_where=f"snapshot_date = '{snapshot_date}'",
    )
    if quarantine.count() > 0:
        write_delta(
            quarantine,
            settings,
            "silver",
            "quarantine",
            mode="append",
            partition_by=["snapshot_date"],
            merge_schema=True,
        )

    checks = summarize(
        [
            check_not_null(deduped, "hospital_id"),
            check_not_null(deduped, "code"),
            check_unique(
                deduped, ["hospital_id", "code", "payer", "plan", "snapshot_date"]
            ),
            check_range(deduped, "gross_charge", 0, 1_000_000),
            check_range(deduped, "negotiated_rate", 0, 1_000_000),
        ]
    )
    return {
        "rows_in": bronze.count(),
        "rows_clean": deduped.count(),
        "rows_quarantined": quarantine.count(),
        "dq": checks,
    }


def clean_hospitals(
    spark: SparkSession, settings: Settings, snapshot_date: str
) -> dict:
    bronze = read_delta(spark, settings, "bronze", "hospital_quality_raw").filter(
        F.col("snapshot_date") == F.lit(snapshot_date).cast("date")
    )
    cleaned = (
        bronze.withColumn("hospital_id", F.trim(F.col("hospital_id")))
        .withColumn("beds", F.col("beds").cast("int"))
        .withColumn("star_rating", F.col("star_rating").cast("double"))
        .withColumn("hcahps_stars", F.col("hcahps_stars").cast("double"))
        .withColumn("readmission_rate", F.col("readmission_rate").cast("double"))
        .dropDuplicates(["hospital_id"])
    )
    write_delta(
        cleaned,
        settings,
        "silver",
        "hospitals",
        mode="overwrite",
        partition_by=["snapshot_date"],
        replace_where=f"snapshot_date = '{snapshot_date}'",
    )
    checks = summarize(
        [
            check_not_null(cleaned, "hospital_id"),
            check_unique(cleaned, ["hospital_id"]),
            check_range(cleaned, "star_rating", 1, 5),
        ]
    )
    return {"rows_in": bronze.count(), "rows_clean": cleaned.count(), "dq": checks}


def clean_encounters(
    spark: SparkSession, settings: Settings, snapshot_date: str
) -> dict:
    bronze = read_delta(spark, settings, "bronze", "encounters_raw").filter(
        F.col("snapshot_date") == F.lit(snapshot_date).cast("date")
    )
    hospitals = read_delta(spark, settings, "silver", "hospitals").filter(
        F.col("snapshot_date") == F.lit(snapshot_date).cast("date")
    )
    parsed = bronze.withColumn(
        "encounter_date", F.to_date(F.col("encounter_date"), "yyyy-MM-dd")
    ).withColumn("billed_amount", F.col("billed_amount").cast("double"))
    # CSV inference types the numeric-looking CPT code as a number; the
    # quarantine table is shared with the price stage (where code is a
    # string), so normalise it here to keep one schema.
    parsed = parsed.withColumn("code", F.col("code").cast("string"))
    valid_hospitals = hospitals.select("hospital_id").distinct()
    flagged = parsed.withColumn(
        "_quarantine_rule",
        F.when(F.col("encounter_date").isNull(), F.lit("bad_date"))
        .when(
            F.col("billed_amount").isNull() | (F.col("billed_amount") < 0),
            F.lit("bad_amount"),
        )
        .otherwise(F.lit(None).cast(StringType())),
    )
    known = flagged.join(valid_hospitals, on="hospital_id", how="left_semi")
    unknown_hospital = flagged.join(valid_hospitals, on="hospital_id", how="left_anti")
    unknown_hospital = unknown_hospital.withColumn(
        "_quarantine_rule", F.lit("unknown_hospital")
    )
    quarantine = flagged.filter(F.col("_quarantine_rule").isNotNull()).unionByName(
        unknown_hospital, allowMissingColumns=True
    )
    good = known.filter(F.col("_quarantine_rule").isNull()).drop("_quarantine_rule")

    write_delta(
        good,
        settings,
        "silver",
        "encounters",
        mode="overwrite",
        partition_by=["snapshot_date"],
        replace_where=f"snapshot_date = '{snapshot_date}'",
    )
    if quarantine.count() > 0:
        write_delta(
            quarantine,
            settings,
            "silver",
            "quarantine",
            mode="append",
            partition_by=["snapshot_date"],
            merge_schema=True,
        )

    checks = summarize(
        [
            check_not_null(good, "encounter_id"),
            check_not_null(good, "hospital_id"),
            check_range(good, "billed_amount", 0, 1_000_000),
        ]
    )
    return {
        "rows_in": bronze.count(),
        "rows_clean": good.count(),
        "rows_quarantined": quarantine.count(),
        "dq": checks,
    }


def run_silver(spark: SparkSession, settings: Settings, snapshot_date: str) -> dict:
    """Run the whole Silver stage for one snapshot date."""
    return {
        "prices": clean_prices(spark, settings, snapshot_date),
        "hospitals": clean_hospitals(spark, settings, snapshot_date),
        "encounters": clean_encounters(spark, settings, snapshot_date),
    }
