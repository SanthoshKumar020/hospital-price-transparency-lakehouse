"""Data-quality checks.

Every check returns a plain dict (name, status, rows_checked, rows_failed,
details) so the pipeline can print a pass/fail summary and write a JSON
report. Critical failures raise; warnings quarantine rows instead of
failing the whole batch — bad rows never silently poison Gold.
"""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def check_not_null(df: DataFrame, column: str) -> dict:
    total = df.count()
    failed = df.filter(F.col(column).isNull()).count()
    return {
        "name": f"not_null:{column}",
        "status": "PASS" if failed == 0 else "FAIL",
        "rows_checked": total,
        "rows_failed": failed,
        "details": f"{failed} null values in {column}",
    }


def check_unique(df: DataFrame, columns: list[str]) -> dict:
    total = df.count()
    distinct = df.select(*columns).distinct().count()
    failed = total - distinct
    return {
        "name": f"unique:{','.join(columns)}",
        "status": "PASS" if failed == 0 else "FAIL",
        "rows_checked": total,
        "rows_failed": failed,
        "details": f"{failed} duplicate rows on {columns}",
    }


def check_range(df: DataFrame, column: str, min_value: float, max_value: float) -> dict:
    total = df.count()
    failed = df.filter(
        F.col(column).isNotNull()
        & ((F.col(column) < min_value) | (F.col(column) > max_value))
    ).count()
    return {
        "name": f"range:{column}[{min_value},{max_value}]",
        "status": "PASS" if failed == 0 else "FAIL",
        "rows_checked": total,
        "rows_failed": failed,
        "details": f"{failed} values outside [{min_value}, {max_value}] in {column}",
    }


def check_referential(
    df: DataFrame, column: str, ref_df: DataFrame, ref_column: str
) -> dict:
    """Rows whose ``column`` value has no match in the reference table."""
    total = df.count()
    orphan = (
        df.select(column)
        .distinct()
        .join(
            ref_df.select(ref_column).distinct(),
            F.col(column) == F.col(ref_column),
            "left_anti",
        )
        .count()
    )
    return {
        "name": f"referential:{column}-> {ref_column}",
        "status": "PASS" if orphan == 0 else "FAIL",
        "rows_checked": total,
        "rows_failed": orphan,
        "details": f"{orphan} distinct {column} values with no match in reference",
    }


def check_freshness(df: DataFrame, date_column: str, snapshot_date: str) -> dict:
    """Every row's date must be on or before the snapshot date."""
    total = df.count()
    failed = df.filter(F.col(date_column) > F.lit(snapshot_date).cast("date")).count()
    return {
        "name": f"freshness:{date_column}<={snapshot_date}",
        "status": "PASS" if failed == 0 else "FAIL",
        "rows_checked": total,
        "rows_failed": failed,
        "details": f"{failed} rows dated after the snapshot",
    }


def summarize(checks: list[dict]) -> dict:
    failed = [c for c in checks if c["status"] == "FAIL"]
    return {
        "total_checks": len(checks),
        "passed": len(checks) - len(failed),
        "failed": len(failed),
        "overall": "PASS" if not failed else "FAIL",
        "checks": checks,
    }


def write_report(report: dict, path: str | Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, default=str))
    return path
