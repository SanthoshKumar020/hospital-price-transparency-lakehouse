"""MRF (Machine Readable File) loading.

Real US hospital price-transparency files come in three shapes (CMS MRF v3):
tall CSV, wide CSV and JSON — and the shape varies hospital by hospital.
These loaders normalise all three into one canonical schema, which is the
same messy-ingestion problem Santhoshkumar handled at Swache.

Canonical columns (all prices in USD):
    hospital_id, hospital_name, code_type, code, description,
    payer, plan, gross_charge, cash_price, negotiated_rate,
    setting, effective_date, snapshot_date, _source_file, _ingested_at
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

CANONICAL_COLUMNS = [
    "hospital_id",
    "hospital_name",
    "code_type",
    "code",
    "description",
    "payer",
    "plan",
    "gross_charge",
    "cash_price",
    "negotiated_rate",
    "setting",
    "effective_date",
    "snapshot_date",
    "_source_file",
    "_ingested_at",
]

# Free-text payer names are inconsistent across hospitals; map known variants
# to one canonical name. Unknown names pass through title-cased.
PAYER_ALIASES = {
    "uhc": "UnitedHealthcare",
    "united healthcare": "UnitedHealthcare",
    "unitedhealthcare": "UnitedHealthcare",
    "bcbs": "Blue Cross Blue Shield",
    "blue cross blue shield": "Blue Cross Blue Shield",
    "blue cross": "Blue Cross Blue Shield",
    "aetna": "Aetna",
    "cigna": "Cigna",
    "medicare": "Medicare",
    "medicaid": "Medicaid",
    "humana": "Humana",
}


def standardize_payer(name: str | None) -> str | None:
    """Map a free-text payer name to its canonical form (pure function)."""
    if name is None:
        return None
    key = " ".join(str(name).strip().lower().split())
    return PAYER_ALIASES.get(key, str(name).strip().title())


def _add_metadata(df: DataFrame, snapshot_date: str, source_file: str) -> DataFrame:
    return (
        df.withColumn("snapshot_date", F.lit(snapshot_date).cast("date"))
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def _cast_prices(df: DataFrame) -> DataFrame:
    for col in ("gross_charge", "cash_price", "negotiated_rate"):
        if col in df.columns:
            df = df.withColumn(col, F.col(col).cast(DoubleType()))
    return df


def normalize_tall(df: DataFrame, snapshot_date: str, source_file: str) -> DataFrame:
    """Tall CSV: one row per (hospital, code, payer, plan)."""
    rename = {
        "hospital_id": "hospital_id",
        "hospital_name": "hospital_name",
        "code_type": "code_type",
        "code": "code",
        "description": "description",
        "payer": "payer",
        "plan": "plan",
        "gross_charge": "gross_charge",
        "cash_price": "cash_price",
        "negotiated_rate": "negotiated_rate",
        "discounted_cash_price": "cash_price",
        "setting": "setting",
        "effective_date": "effective_date",
    }
    for src, dst in rename.items():
        if src in df.columns and src != dst:
            df = df.withColumnRenamed(src, dst)
    for col in CANONICAL_COLUMNS:
        if col not in df.columns:
            df = df.withColumn(col, F.lit(None).cast(StringType()))
    df = _cast_prices(df)
    df = df.withColumn("code_type", F.upper(F.col("code_type")))
    return _add_metadata(df.select(*CANONICAL_COLUMNS), snapshot_date, source_file)


def normalize_wide(df: DataFrame, snapshot_date: str, source_file: str) -> DataFrame:
    """Wide CSV: one row per (hospital, code); one column per payer.

    Columns: hospital_id, hospital_name, code_type, code, description,
    gross_charge, cash_price, setting, effective_date, then <Payer> columns
    holding that payer's negotiated rate.
    """
    id_cols = [
        "hospital_id",
        "hospital_name",
        "code_type",
        "code",
        "description",
        "gross_charge",
        "cash_price",
        "setting",
        "effective_date",
    ]
    payer_cols = [c for c in df.columns if c not in id_cols]
    if not payer_cols:
        raise ValueError(f"wide MRF has no payer columns: {df.columns}")
    stack_expr = ", ".join(f"'{c}', `{c}`" for c in payer_cols)
    melted = df.select(
        *[F.col(c) for c in id_cols if c in df.columns],
        F.expr(f"stack({len(payer_cols)}, {stack_expr}) as (payer, negotiated_rate)"),
    )
    melted = melted.withColumn("plan", F.lit("Standard"))
    return normalize_tall(melted, snapshot_date, source_file)


def normalize_json(df: DataFrame, snapshot_date: str, source_file: str) -> DataFrame:
    """JSON MRF (CMS v3 shape): one document per hospital with a
    ``standard_charges`` array; each entry carries payer-specific rates."""
    exploded = df.select(
        F.col("hospital_id"),
        F.col("hospital_name"),
        F.explode("standard_charges").alias("charge"),
    ).select(
        "hospital_id",
        "hospital_name",
        F.col("charge.code_type").alias("code_type"),
        F.col("charge.code").alias("code"),
        F.col("charge.description").alias("description"),
        F.col("charge.payer").alias("payer"),
        F.col("charge.plan").alias("plan"),
        F.col("charge.gross_charge").alias("gross_charge"),
        F.col("charge.cash_price").alias("cash_price"),
        F.col("charge.negotiated_rate").alias("negotiated_rate"),
        F.col("charge.setting").alias("setting"),
        F.col("charge.effective_date").alias("effective_date"),
    )
    return normalize_tall(exploded, snapshot_date, source_file)


def load_mrf_file(spark: SparkSession, path: str, snapshot_date: str) -> DataFrame:
    """Detect a file's MRF shape and normalise it to the canonical schema."""
    source_file = path.split("/")[-1]
    if path.lower().endswith(".json"):
        raw = spark.read.option("multiline", "true").json(path)
        return normalize_json(raw, snapshot_date, source_file)
    raw = spark.read.option("header", "true").option("inferSchema", "false").csv(path)
    if "payer" in raw.columns:
        return normalize_tall(raw, snapshot_date, source_file)
    return normalize_wide(raw, snapshot_date, source_file)


# Keep a stable public schema for tests that build DataFrames by hand.
CANONICAL_SCHEMA = StructType(
    [StructField(c, StringType(), True) for c in CANONICAL_COLUMNS]
)
