"""
extract.py
Pulls daily prices from Twelve Data and analyst recommendations from Finnhub.
Uploads both to GCS for the given trading day.

Usage: python extract.py <trading_day>
Example: python extract.py 2026-04-23
"""

import os
import sys
import requests
import pandas as pd
from dotenv import load_dotenv
from google.cloud import storage

# Load environment variables from .env file
load_dotenv("/usr/local/airflow/include/.env", override=True)

# Configuration
SYMBOL = "AAPL"
BUCKET_NAME = "capitaledge-staging-data"
TWELVE_API_KEY = os.getenv("TWELVE_DATA_KEY")
FINNHUB_API_KEY = os.getenv("FINNHUB_KEY")


def get_twelve_data_prices(symbol):
    """Fetch the last 90 days of daily prices from Twelve Data."""
    url = "https://api.twelvedata.com/time_series"
    params = {
        "symbol": symbol,
        "interval": "1day",
        "outputsize": 90,
        "apikey": TWELVE_API_KEY
    }
    response = requests.get(url, params=params)
    data = response.json()
    return data["values"]


def get_finnhub_recommendations(symbol):
    """Fetch analyst recommendations from Finnhub."""
    url = "https://finnhub.io/api/v1/stock/recommendation"
    params = {
        "symbol": symbol,
        "token": FINNHUB_API_KEY
    }
    response = requests.get(url, params=params)
    return response.json()


def find_trading_day_record(prices, target_date):
    """
    Find the record for target_date.
    If not found (weekend/holiday), return the most recent trading day available.
    """
    for record in prices:
        if record["datetime"] == target_date:
            return record, target_date

    # Fallback: use the most recent trading day available
    latest_record = prices[0]  # Twelve Data returns newest first
    return latest_record, latest_record["datetime"]


def upload_to_gcs(client, bucket_name, blob_path, json_text):
    """Upload JSON text to GCS at the given path."""
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_path)
    blob.upload_from_string(json_text, content_type="application/json")


def main(trading_day):
    print(f"=== Starting extraction for {trading_day} ===")

    client = storage.Client()

    # --- Extract and upload daily price ---
    print(f"Fetching Twelve Data prices for {SYMBOL}...")
    prices = get_twelve_data_prices(SYMBOL)

    day_record, actual_date = find_trading_day_record(prices, trading_day)

    if actual_date != trading_day:
        print(
            f"Note: {trading_day} has no data (weekend/holiday). Using {actual_date} instead.")

    # Upload price to GCS
    daily_price = pd.DataFrame([day_record])
    price_blob_path = f"twelve_data/AAPL_{actual_date}.json"
    price_json = daily_price.to_json(orient="records", lines=True)
    upload_to_gcs(client, BUCKET_NAME, price_blob_path, price_json)
    print(
        f"Uploaded price for {actual_date} to gs://{BUCKET_NAME}/{price_blob_path}")

    # --- Extract and upload Finnhub recommendations ---
    print(f"Fetching Finnhub recommendations for {SYMBOL}...")
    recommendations = get_finnhub_recommendations(SYMBOL)

    df_recs = pd.DataFrame(recommendations)
    recs_blob_path = f"finnhub/AAPL_recommendations_{actual_date}.json"
    recs_json = df_recs.to_json(orient="records", lines=True)
    upload_to_gcs(client, BUCKET_NAME, recs_blob_path, recs_json)
    print(
        f"Uploaded {len(df_recs)} recommendations to gs://{BUCKET_NAME}/{recs_blob_path}")

    # Write actual_date to a file so the load script knows which file to read
    with open("/tmp/actual_trading_day.txt", "w") as f:
        f.write(actual_date)

    print(f"=== Extraction complete for {actual_date} ===")
    return actual_date


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python extract.py <trading_day>")
        print("Example: python extract.py 2026-04-23")
        sys.exit(1)

    trading_day = sys.argv[1]
    main(trading_day)
