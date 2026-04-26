"""
load_to_bronze.py
Loads the daily price file and the recommendations file from GCS into BigQuery Bronze tables.
Uses idempotency check for prices; WRITE_TRUNCATE for recommendations.

Usage: python load_to_bronze.py
(Reads the actual trading day from /tmp/actual_trading_day.txt, written by extract.py)
"""

import os
from dotenv import load_dotenv
from google.cloud import bigquery

# Load environment variables
load_dotenv("/usr/local/airflow/include/.env", override=True)

# Configuration
BUCKET_NAME = "capitaledge-staging-data"
PRICES_TABLE = "capitaledge-etl.bronze.bronze_prices"
RECOMMENDATIONS_TABLE = "capitaledge-etl.bronze.bronze_recommendations"


def read_trading_day():
    """Read the actual trading day from the file written by extract.py."""
    with open("/tmp/actual_trading_day.txt", "r") as f:
        return f.read().strip()


def load_price_with_check(client, trading_day):
    """Load the daily price file into Bronze only if that day isn't already there."""
    gcs_uri = f"gs://{BUCKET_NAME}/twelve_data/AAPL_{trading_day}.json"

    # Check if this trading day already exists
    check_query = f"""
    SELECT COUNT(*) AS existing_rows
    FROM `{PRICES_TABLE}`
    WHERE datetime = '{trading_day}'
    """

    existing_count = list(client.query(check_query).result())[
        0]["existing_rows"]

    if existing_count > 0:
        print(
            f"Skipped prices — {trading_day} already in Bronze ({existing_count} row)")
        return

    # Load the file
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition="WRITE_APPEND",
        autodetect=False
    )

    load_job = client.load_table_from_uri(
        gcs_uri, PRICES_TABLE, job_config=job_config)
    load_job.result()
    print(f"Loaded {load_job.output_rows} price row(s) into {PRICES_TABLE}")


def replace_recommendations(client, trading_day):
    """Replace the recommendations table with the latest snapshot."""
    gcs_uri = f"gs://{BUCKET_NAME}/finnhub/AAPL_recommendations_{trading_day}.json"

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition="WRITE_TRUNCATE",
        autodetect=False
    )

    load_job = client.load_table_from_uri(
        gcs_uri, RECOMMENDATIONS_TABLE, job_config=job_config)
    load_job.result()
    print(
        f"Replaced {RECOMMENDATIONS_TABLE} with {load_job.output_rows} fresh rows")


def main():
    trading_day = read_trading_day()
    print(f"=== Starting Bronze load for {trading_day} ===")

    bq_client = bigquery.Client()

    # Load prices (idempotent — skips if exists)
    load_price_with_check(bq_client, trading_day)

    # Replace recommendations (always fresh)
    replace_recommendations(bq_client, trading_day)

    print(f"=== Bronze load complete for {trading_day} ===")


if __name__ == "__main__":
    main()
