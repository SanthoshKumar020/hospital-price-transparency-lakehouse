"""Airflow DAG: weekly hospital price-transparency pipeline.

Bronze -> Silver -> Gold, one snapshot per run (the latest snapshot found
in the landing area). Each task calls the same ``src/hpt_lakehouse``
functions the Databricks notebooks and ``python main.py`` call, so the
orchestrated run and the local run cannot drift apart.

Install Airflow to parse this DAG (it is not needed to run the pipeline
locally):  pip install "apache-airflow==3.0.6"
Validate:  python -c "from airflow.models import DagBag; b = DagBag(dag_folder='dags', include_examples=False); print(b.import_errors)"
"""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)  # repo root, for main.latest_snapshot

from airflow import DAG
from airflow.operators.python import PythonOperator

from hpt_lakehouse.bronze import run_bronze
from hpt_lakehouse.config import load_settings
from hpt_lakehouse.gold import run_gold
from hpt_lakehouse.silver import run_silver
from hpt_lakehouse.spark import get_spark


def _latest_snapshot() -> str:
    """Newest snapshot date present in the landing area."""
    from main import latest_snapshot

    return latest_snapshot(load_settings().base_path)


def _bronze(**_context):
    settings = load_settings()
    return run_bronze(get_spark(settings), settings, _latest_snapshot())


def _silver(**_context):
    settings = load_settings()
    return run_silver(get_spark(settings), settings, _latest_snapshot())


def _gold(**_context):
    settings = load_settings()
    return run_gold(get_spark(settings), settings, _latest_snapshot())


with DAG(
    dag_id="hpt_mrf_pipeline",
    description="Weekly hospital MRF price-transparency lakehouse (Bronze -> Silver -> Gold)",
    schedule="@weekly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"retries": 2},
    tags=["data-engineering", "healthcare", "delta-lake"],
) as dag:
    bronze = PythonOperator(task_id="bronze_ingest", python_callable=_bronze)
    silver = PythonOperator(task_id="silver_clean", python_callable=_silver)
    gold = PythonOperator(task_id="gold_model", python_callable=_gold)

    bronze >> silver >> gold
