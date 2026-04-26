"""
CapitalEdge ETL Pipeline DAG

Runs daily to:
1. Extract daily prices (Twelve Data) + analyst recommendations (Finnhub) → GCS
2. Load both files from GCS → BigQuery Bronze tables
3. Transform Bronze → Silver (clean, dedupe, add derived columns)
4. Transform Silver → Gold (enriched with as-of join + price signal)
"""

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from datetime import datetime, timedelta

# DAG default arguments
default_args = {
    'owner': 'capitaledge',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# Paths inside the Docker container
SCRIPTS_DIR = "/usr/local/airflow/include/scripts"
SQL_DIR = "/usr/local/airflow/include/sql"

# Path to credentials (for BashOperator tasks)
GCP_KEY_PATH = "/usr/local/airflow/include/gcp-key.json"

with DAG(
    dag_id='capitaledge_etl_pipeline',
    default_args=default_args,
    description='Daily ETL: APIs → GCS → Bronze → Silver → Gold',
    schedule='@daily',
    start_date=datetime(2026, 4, 23),
    catchup=False,
    tags=['capitaledge', 'etl'],
    template_searchpath=['/usr/local/airflow/include'],
) as dag:

    # Task 1: Extract from APIs and upload to GCS
    extract = BashOperator(
        task_id='extract_to_gcs',
        bash_command=(
            f"export GOOGLE_APPLICATION_CREDENTIALS={GCP_KEY_PATH} && "
            f"python {SCRIPTS_DIR}/extract.py {{{{ ds }}}}"
        ),
    )

    # Task 2: Load GCS files into Bronze
    load_bronze = BashOperator(
        task_id='load_to_bronze',
        bash_command=(
            f"export GOOGLE_APPLICATION_CREDENTIALS={GCP_KEY_PATH} && "
            f"python {SCRIPTS_DIR}/load_to_bronze.py"
        ),
    )

    # Task 3: Transform Bronze → Silver
    transform_silver = BigQueryInsertJobOperator(
        task_id='transform_bronze_to_silver',
        configuration={
            "query": {
                "query": "{% include 'sql/03_transform_bronze_to_silver.sql' %}",
                "useLegacySql": False,
            }
        },
        location='europe-west1',
    )

    # Task 4: Transform Silver → Gold
    transform_gold = BigQueryInsertJobOperator(
        task_id='transform_silver_to_gold',
        configuration={
            "query": {
                "query": "{% include 'sql/04_transform_silver_to_gold.sql' %}",
                "useLegacySql": False,
            }
        },
        location='europe-west1',
    )

    # Set task dependencies (execution order)
    extract >> load_bronze >> transform_silver >> transform_gold
