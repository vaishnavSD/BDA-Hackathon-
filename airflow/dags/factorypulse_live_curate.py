"""Hourly curation of the Spark streaming Bronze lake."""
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
    "factorypulse_live_bronze_silver_gold",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args=args,
    tags=["factorypulse", "streaming", "quality", "gold"],
) as dag:
    curate = BashOperator(
        task_id="curate_streaming_bronze",
        bash_command=f"cd {ROOT} && python src/live_gold.py",
    )
