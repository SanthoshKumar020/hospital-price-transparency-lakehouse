"""Slowly Changing Dimension Type 2 merge (pure DataFrame logic).

Given the current dimension (with ``valid_from``, ``valid_to``, ``is_current``)
and a new snapshot of the same grain, this closes rows whose tracked
attributes changed, keeps unchanged rows untouched, and inserts new rows.
It works on plain DataFrames, so it is unit-testable without Delta — and the
same logic runs on Databricks and locally.

Contract:
- ``key_cols``: business key, e.g. ``["hospital_id"]``.
- ``tracked_cols``: attributes whose change opens a new version.
- ``effective_date``: the date the new snapshot becomes valid (``YYYY-MM-DD``).
- Open-ended ``valid_to`` is ``9999-12-31``; closed rows get
  ``valid_to = effective_date - 1 day`` and ``is_current = 0``.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

OPEN_ENDED = "9999-12-31"


def _change_flag(
    new: DataFrame, current: DataFrame, key_cols, tracked_cols
) -> DataFrame:
    """New rows annotated with whether the business key is new or changed."""
    joined = new.alias("n").join(current.alias("c"), on=key_cols, how="left")
    changed = F.lit(False)
    for col in tracked_cols:
        changed = changed | ~(
            F.coalesce(F.col(f"n.{col}").cast("string"), F.lit("__null__"))
            == F.coalesce(F.col(f"c.{col}").cast("string"), F.lit("__null__"))
        )
    is_new = F.col(f"c.{key_cols[0]}").isNull()
    flagged = joined.withColumn("_is_new", is_new).withColumn(
        "_is_changed", (~is_new) & changed
    )
    # The join duplicates every non-key column (n.* and c.*); keep only the
    # new side's values, or later selects hit "ambiguous reference" errors.
    return flagged.select(
        *[F.col(f"n.{c}").alias(c) for c in new.columns],
        "_is_new",
        "_is_changed",
    )


def scd2_merge(
    existing: DataFrame | None,
    new_snapshot: DataFrame,
    key_cols: list[str],
    tracked_cols: list[str],
    effective_date: str,
) -> DataFrame:
    """Return the updated SCD2 dimension for ``effective_date``."""
    stamped_new = (
        new_snapshot.withColumn("valid_from", F.lit(effective_date).cast("date"))
        .withColumn("valid_to", F.lit(OPEN_ENDED).cast("date"))
        .withColumn("is_current", F.lit(1))
    )
    if existing is None:
        return stamped_new

    current = existing.filter(F.col("is_current") == 1)
    history = existing.filter(F.col("is_current") == 0)
    flagged = _change_flag(stamped_new, current, key_cols, tracked_cols)

    changed_keys = flagged.filter(F.col("_is_changed")).select(*key_cols).distinct()

    # Close the old versions of changed rows.
    closed = (
        current.join(changed_keys, on=key_cols, how="inner")
        .withColumn("valid_to", F.date_sub(F.lit(effective_date).cast("date"), 1))
        .withColumn("is_current", F.lit(0))
    )
    untouched = current.join(changed_keys, on=key_cols, how="left_anti")
    inserts = flagged.filter(F.col("_is_new") | F.col("_is_changed")).drop(
        "_is_new", "_is_changed"
    )
    # Drop the join's duplicated current-side columns if the snapshot lacks them.
    keep_cols = [c for c in stamped_new.columns]
    inserts = inserts.select(*keep_cols)

    return history.unionByName(untouched).unionByName(closed).unionByName(inserts)
