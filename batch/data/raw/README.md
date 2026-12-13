# Historical input dataset

The batch ETL and Airflow DAG expect the AI4I 2020 Predictive Maintenance dataset at:

```text
batch/data/raw/ai4i2020.csv
```

Obtain the dataset from the official UCI Machine Learning Repository entry for **AI4I 2020 Predictive Maintenance Dataset**. Place the downloaded CSV at the exact path above and retain the original column names; the Silver job performs the column renaming.

The raw CSV is intentionally not committed to Git. Check `.gitignore` before adding data, and do not commit large source datasets without agreement from the project team.

After placing the file, run the Airflow DAG `factorypulse_bronze_silver_gold` or execute the scripts in order: `src/bronze.py`, `src/silver.py`, `src/quality_checks.py`, then `src/gold.py`.
