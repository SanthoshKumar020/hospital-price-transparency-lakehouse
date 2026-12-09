"""Gold layer: star schema + business marts (Spark SQL).

Dimensions:
- ``dim_hospital`` — SCD Type 2 on beds / star rating / HCAHPS, so a
  hospital's attribute history survives across MRF snapshots.
- ``dim_procedure``, ``dim_payer``, ``dim_date`` — conformed dimensions.

Facts:
- ``fact_price`` — one row per (hospital, procedure, payer, snapshot):
  gross, cash and negotiated prices plus discount depth.
- ``fact_encounter`` — encounters joined to the price in force, so every
  visit carries what the hospital actually charges for it.

Marts (each answers a question a hospital CFO or a patient would ask):
- ``mart_price_variation`` — min / median / max negotiated price per
  procedure across hospitals, and the spread ratio.
- ``mart_top_expensive_procedures`` — procedures by median negotiated price.
- ``mart_payer_mix`` — which payers pay most / least per procedure.
- ``mart_price_vs_quality`` — average price vs CMS star rating per hospital.
- ``mart_price_changes`` — snapshot-over-snapshot movers (SCD showcase).
- ``mart_discount_depth`` — gross vs cash vs negotiated discount by hospital.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Settings
from .scd2 import scd2_merge
from .spark import read_delta, table_exists, write_delta

# CPT -> service category (the 12 procedures in the sample data; anything
# else is "Other" — the mapping is explicit, not guessed per row).
PROCEDURE_CATEGORIES = {
    "70553": "Imaging",
    "70551": "Imaging",
    "74177": "Imaging",
    "71046": "Imaging",
    "76700": "Imaging",
    "80053": "Laboratory",
    "85025": "Laboratory",
    "93000": "Diagnostic",
    "99213": "Outpatient Visit",
    "45378": "Procedure",
    "43239": "Procedure",
    "27447": "Surgery",
}


def _category_expr() -> F.Column:
    """Procedure -> category as a native Spark expression (no Python UDF)."""
    mapping = F.create_map(
        *[
            lit
            for kv in PROCEDURE_CATEGORIES.items()
            for lit in (F.lit(kv[0]), F.lit(kv[1]))
        ]
    )
    return F.coalesce(mapping[F.col("procedure_code")], F.lit("Other"))


def build_dim_procedure(spark: SparkSession, settings: Settings) -> DataFrame:
    prices = read_delta(spark, settings, "silver", "prices")
    dim = (
        prices.select("code", "code_type", "description")
        .distinct()
        .withColumnRenamed("code", "procedure_code")
        .withColumn("category", _category_expr())
    )
    write_delta(dim, settings, "gold", "dim_procedure", mode="overwrite")
    return dim


def build_dim_payer(spark: SparkSession, settings: Settings) -> DataFrame:
    prices = read_delta(spark, settings, "silver", "prices")
    dim = (
        prices.select("payer")
        .distinct()
        .withColumn(
            "payer_type",
            F.when(
                F.col("payer").isin("Medicare", "Medicaid"), F.lit("Public")
            ).otherwise(F.lit("Commercial")),
        )
    )
    write_delta(dim, settings, "gold", "dim_payer", mode="overwrite")
    return dim


def build_dim_date(
    spark: SparkSession, settings: Settings, snapshot_date: str
) -> DataFrame:
    encounters = read_delta(spark, settings, "silver", "encounters")
    dates = encounters.select(F.col("encounter_date").alias("date")).distinct()
    # One-row snapshot date via SQL (no createDataFrame — keeps the pipeline
    # free of Python workers).
    dates = dates.union(
        spark.sql(f"SELECT CAST('{snapshot_date}' AS DATE) AS date")
    ).distinct()
    dim = (
        dates.withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
        .withColumn("quarter", F.quarter("date"))
    )
    write_delta(dim, settings, "gold", "dim_date", mode="overwrite")
    return dim


def build_dim_hospital(
    spark: SparkSession, settings: Settings, snapshot_date: str
) -> DataFrame:
    snapshot = read_delta(spark, settings, "silver", "hospitals").filter(
        F.col("snapshot_date") == F.lit(snapshot_date).cast("date")
    )
    existing = None
    if table_exists(spark, settings, "gold", "dim_hospital"):
        existing = read_delta(spark, settings, "gold", "dim_hospital")
    merged = scd2_merge(
        existing,
        snapshot.drop("snapshot_date", "_source_file", "_ingested_at"),
        key_cols=["hospital_id"],
        tracked_cols=["beds", "star_rating", "hcahps_stars"],
        effective_date=snapshot_date,
    )
    write_delta(merged, settings, "gold", "dim_hospital", mode="overwrite")
    return merged


def build_fact_price(spark: SparkSession, settings: Settings) -> DataFrame:
    prices = read_delta(spark, settings, "silver", "prices")
    fact = prices.withColumn(
        "discount_vs_gross_pct",
        F.when(
            F.col("gross_charge").isNotNull() & (F.col("gross_charge") > 0),
            (F.col("gross_charge") - F.col("negotiated_rate"))
            / F.col("gross_charge")
            * 100,
        ),
    ).withColumn(
        "cash_discount_pct",
        F.when(
            F.col("gross_charge").isNotNull() & (F.col("gross_charge") > 0),
            (F.col("gross_charge") - F.col("cash_price")) / F.col("gross_charge") * 100,
        ),
    )
    write_delta(
        fact,
        settings,
        "gold",
        "fact_price",
        mode="overwrite",
        partition_by=["snapshot_date"],
    )
    return fact


def build_fact_encounter(spark: SparkSession, settings: Settings) -> DataFrame:
    encounters = read_delta(spark, settings, "silver", "encounters")
    prices = read_delta(spark, settings, "silver", "prices").select(
        "hospital_id", "code", "payer", "snapshot_date", "negotiated_rate"
    )
    fact = encounters.join(
        prices,
        on=["hospital_id", "code", "payer", "snapshot_date"],
        how="left",
    )
    write_delta(
        fact,
        settings,
        "gold",
        "fact_encounter",
        mode="overwrite",
        partition_by=["snapshot_date"],
    )
    return fact


def build_marts(spark: SparkSession, settings: Settings) -> dict:
    """Gold marts, written with Spark SQL over the fact/dimension views."""
    read_delta(spark, settings, "gold", "fact_price").createOrReplaceTempView(
        "fact_price"
    )
    read_delta(spark, settings, "gold", "fact_encounter").createOrReplaceTempView(
        "fact_encounter"
    )
    read_delta(spark, settings, "gold", "dim_hospital").filter(
        F.col("is_current") == 1
    ).createOrReplaceTempView("dim_hospital")
    read_delta(spark, settings, "gold", "dim_procedure").createOrReplaceTempView(
        "dim_procedure"
    )

    queries = {
        "mart_price_variation": """
            SELECT p.procedure_code, p.description, p.category,
                   COUNT(DISTINCT f.hospital_id) AS n_hospitals,
                   MIN(f.negotiated_rate) AS min_price,
                   PERCENTILE_APPROX(f.negotiated_rate, 0.5) AS median_price,
                   MAX(f.negotiated_rate) AS max_price,
                   ROUND(MAX(f.negotiated_rate) / NULLIF(MIN(f.negotiated_rate), 0), 2)
                       AS spread_ratio
            FROM fact_price f
            JOIN dim_procedure p ON f.code = p.procedure_code
            WHERE f.negotiated_rate IS NOT NULL
            GROUP BY p.procedure_code, p.description, p.category
            ORDER BY spread_ratio DESC
        """,
        "mart_top_expensive_procedures": """
            SELECT p.procedure_code, p.description, p.category,
                   PERCENTILE_APPROX(f.negotiated_rate, 0.5) AS median_negotiated,
                   AVG(f.gross_charge) AS avg_gross_charge,
                   COUNT(*) AS n_price_points
            FROM fact_price f
            JOIN dim_procedure p ON f.code = p.procedure_code
            WHERE f.negotiated_rate IS NOT NULL
            GROUP BY p.procedure_code, p.description, p.category
            ORDER BY median_negotiated DESC
            LIMIT 10
        """,
        "mart_payer_mix": """
            SELECT payer, COUNT(DISTINCT hospital_id) AS n_hospitals,
                   COUNT(*) AS n_price_points,
                   ROUND(AVG(negotiated_rate), 2) AS avg_negotiated,
                   ROUND(MIN(negotiated_rate), 2) AS min_negotiated,
                   ROUND(MAX(negotiated_rate), 2) AS max_negotiated
            FROM fact_price
            WHERE negotiated_rate IS NOT NULL
            GROUP BY payer
            ORDER BY avg_negotiated DESC
        """,
        "mart_price_vs_quality": """
            SELECT h.hospital_id, h.hospital_name, h.state, h.star_rating,
                   h.hcahps_stars,
                   ROUND(AVG(f.negotiated_rate), 2) AS avg_negotiated_price,
                   COUNT(*) AS n_price_points
            FROM fact_price f
            JOIN dim_hospital h ON f.hospital_id = h.hospital_id
            WHERE f.negotiated_rate IS NOT NULL
            GROUP BY h.hospital_id, h.hospital_name, h.state, h.star_rating, h.hcahps_stars
            ORDER BY avg_negotiated_price DESC
        """,
        "mart_price_changes": """
            WITH snap AS (
                SELECT hospital_id, code, payer, snapshot_date,
                       AVG(negotiated_rate) AS avg_rate
                FROM fact_price
                WHERE negotiated_rate IS NOT NULL
                GROUP BY hospital_id, code, payer, snapshot_date
            )
            SELECT a.hospital_id, a.code, a.payer,
                   a.avg_rate AS old_rate, b.avg_rate AS new_rate,
                   ROUND((b.avg_rate - a.avg_rate) / NULLIF(a.avg_rate, 0) * 100, 2)
                       AS pct_change
            FROM snap a
            JOIN snap b
              ON a.hospital_id = b.hospital_id
             AND a.code = b.code AND a.payer = b.payer
             AND b.snapshot_date > a.snapshot_date
            ORDER BY ABS(pct_change) DESC
        """,
        "mart_discount_depth": """
            SELECT hospital_id,
                   ROUND(AVG(discount_vs_gross_pct), 1) AS avg_negotiated_discount_pct,
                   ROUND(AVG(cash_discount_pct), 1) AS avg_cash_discount_pct,
                   COUNT(*) AS n_price_points
            FROM fact_price
            WHERE discount_vs_gross_pct IS NOT NULL
            GROUP BY hospital_id
            ORDER BY avg_negotiated_discount_pct DESC
        """,
    }
    counts = {}
    for name, sql in queries.items():
        df = spark.sql(sql)
        write_delta(df, settings, "gold", name, mode="overwrite")
        counts[name] = df.count()
    return counts


def run_gold(spark: SparkSession, settings: Settings, snapshot_date: str) -> dict:
    """Run the whole Gold stage for one snapshot date."""
    dim_procedure = build_dim_procedure(spark, settings)
    dim_payer = build_dim_payer(spark, settings)
    dim_date = build_dim_date(spark, settings, snapshot_date)
    dim_hospital = build_dim_hospital(spark, settings, snapshot_date)
    fact_price = build_fact_price(spark, settings)
    fact_encounter = build_fact_encounter(spark, settings)
    marts = build_marts(spark, settings)
    return {
        "dim_procedure": dim_procedure.count(),
        "dim_payer": dim_payer.count(),
        "dim_date": dim_date.count(),
        "dim_hospital": dim_hospital.count(),
        "dim_hospital_current": dim_hospital.filter(F.col("is_current") == 1).count(),
        "fact_price": fact_price.count(),
        "fact_encounter": fact_encounter.count(),
        "marts": marts,
    }
