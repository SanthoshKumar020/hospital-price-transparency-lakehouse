"""Local runner: Bronze -> Silver -> Gold, end to end.

Usage:
    python main.py [--snapshot-date YYYY-MM-DD] [--base-path PATH]

On Databricks the same stages run as three notebook tasks in a Lakeflow Job
(see ``notebooks/``) — the functions called here are the same ones the
notebooks call, so local and Databricks runs cannot drift apart.

The run prints a stage summary and writes two JSON reports:
``data/outputs/dq_report.json`` (every data-quality check) and
``data/outputs/run_summary.json`` (row counts per stage).
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from hpt_lakehouse import __version__
from hpt_lakehouse.bronze import run_bronze
from hpt_lakehouse.config import load_settings
from hpt_lakehouse.dq import write_report
from hpt_lakehouse.gold import run_gold
from hpt_lakehouse.silver import run_silver
from hpt_lakehouse.spark import get_spark


def latest_snapshot(base_path: Path) -> str:
    """Newest snapshot date present under data/raw/mrf/."""
    mrf_dir = base_path / "data" / "raw" / "mrf"
    snapshots = (
        sorted(p.name for p in mrf_dir.iterdir() if p.is_dir())
        if mrf_dir.exists()
        else []
    )
    if not snapshots:
        raise SystemExit(
            "no snapshots found under data/raw/mrf/ — run scripts/generate_sample_data.py first"
        )
    return snapshots[-1]


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run the price-transparency lakehouse locally."
    )
    parser.add_argument(
        "--snapshot-date",
        default=None,
        help="Snapshot to process (default: latest in data/raw/mrf)",
    )
    parser.add_argument(
        "--base-path", default=None, help="Project root (default: auto-detected)"
    )
    args = parser.parse_args()

    settings = load_settings(args.base_path)
    snapshot_date = args.snapshot_date or latest_snapshot(settings.base_path)
    spark = get_spark(settings)
    print(
        f"hospital-price-transparency-lakehouse v{__version__} | mode={settings.mode} | snapshot={snapshot_date}"
    )

    bronze = run_bronze(spark, settings, snapshot_date)
    print(
        f"[bronze] mrf={bronze['mrf']} encounters={bronze['encounters']} quality={bronze['hospital_quality']}"
    )

    silver = run_silver(spark, settings, snapshot_date)
    for stage, result in silver.items():
        dq = result["dq"]
        print(
            f"[silver:{stage}] in={result['rows_in']} clean={result['rows_clean']} "
            f"quarantined={result.get('rows_quarantined', 0)} dq={dq['overall']} "
            f"({dq['passed']}/{dq['total_checks']} checks passed)"
        )

    gold = run_gold(spark, settings, snapshot_date)
    print(f"[gold] dims+facts={ {k: v for k, v in gold.items() if k != 'marts'} }")
    print(f"[gold] marts={gold['marts']}")

    dq_report = {
        "snapshot_date": snapshot_date,
        "silver": {stage: result["dq"] for stage, result in silver.items()},
    }
    report_path = write_report(dq_report, settings.outputs_path / "dq_report.json")
    summary_path = write_report(
        {
            "snapshot_date": snapshot_date,
            "bronze": bronze,
            "silver": silver,
            "gold": gold,
        },
        settings.outputs_path / "run_summary.json",
    )
    print(f"[reports] {report_path} | {summary_path}")

    failed = any(result["dq"]["overall"] == "FAIL" for result in silver.values())
    if failed:
        print(
            "[dq] WARNING: some quality checks failed — see dq_report.json (bad rows are in silver_quarantine)"
        )
    print("[done] pipeline complete")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
