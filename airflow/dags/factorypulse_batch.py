"""Hourly Bronze/Silver/Gold DAG; mount repo and Spark/Python dependencies into Airflow worker."""
from datetime import datetime,timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
ROOT="/opt/factorypulse"; args={"owner":"factorypulse","retries":2,"retry_delay":timedelta(minutes=3)}
with DAG("factorypulse_bronze_silver_gold",start_date=datetime(2026,1,1),schedule="@hourly",catchup=False,default_args=args,tags=["factorypulse","batch"]) as dag:
    bronze=BashOperator(task_id="bronze",bash_command=f"cd {ROOT}/batch && python src/bronze.py")
    silver=BashOperator(task_id="silver",bash_command=f"cd {ROOT}/batch && python src/silver.py")
    gold=BashOperator(task_id="gold",bash_command=f"cd {ROOT}/batch && python src/gold.py")
    bronze >> silver >> gold
