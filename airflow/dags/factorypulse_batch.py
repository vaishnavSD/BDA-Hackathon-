"""Hourly Bronze/Silver/Gold ETL with a blocking Silver quality gate."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

ROOT = "/opt/factorypulse/batch"
args = {
    "owner": "factorypulse",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    "factorypulse_bronze_silver_gold",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args=args,
    tags=["factorypulse", "batch", "quality"],
) as dag:
    bronze = BashOperator(
        task_id="bronze_ingestion",
        bash_command=f"cd {ROOT} && python src/bronze.py",
    )
    silver = BashOperator(
        task_id="silver_cleaning",
        bash_command=f"cd {ROOT} && python src/silver.py",
    )
    quality = BashOperator(
        task_id="silver_quality_gate",
        bash_command=f"cd {ROOT} && python src/quality_checks.py",
    )
    gold = BashOperator(
        task_id="gold_analytics",
        bash_command=f"cd {ROOT} && python src/gold.py",
    )

    bronze >> silver >> quality >> gold
