# CapitalEdge Analytics — End-to-End ETL Pipeline

A production-ready data pipeline that ingests financial market data from public APIs, processes it through a Bronze/Silver/Gold medallion architecture in Google BigQuery, and surfaces actionable insights via a Looker Studio dashboard. Orchestrated with Apache Airflow.

---

## Business Context

CapitalEdge Analytics is a financial services firm that needs timely, accurate market data to support investment recommendations. This pipeline replaces a manual, error-prone data process with an automated daily workflow that:

- Ingests stock price data and analyst recommendations from external APIs
- Stages raw data in cloud storage for auditability
- Transforms data into clean, analyst-ready tables
- Surfaces insights in a self-serve dashboard
- Runs idempotently — safe to re-trigger any day without creating duplicates

---

## Architecture

```
┌───────────────┐    ┌───────────────┐    ┌───────────────┐    ┌───────────────┐
│   APIs        │───▶│   GCS Bucket  │───▶│   BigQuery    │───▶│   Looker      │
│ • Twelve Data │    │  (Staging)    │    │ Bronze/Silver │    │   Studio      │
│ • Finnhub     │    │   JSONL files │    │   /Gold       │    │  Dashboard    │
└───────────────┘    └───────────────┘    └───────────────┘    └───────────────┘
        ▲
        │
   ┌─────────────────────────────────────────────────────────────┐
   │              Apache Airflow (Astro CLI)                     │
   │   Daily DAG: Extract → Load → Transform Silver → Gold       │
   └─────────────────────────────────────────────────────────────┘
```

**Data Layers (Medallion Architecture):**
- **Bronze** — raw data as-loaded, append-only, with idempotency checks
- **Silver** — cleaned, typed, with derived columns (e.g., `daily_change`)
- **Gold** — enriched with as-of joins between prices and analyst snapshots, with built-in price signals (BUY/HOLD/SELL)

---

## Tech Stack

| Layer | Technology ||---|---|
| Cloud | Google Cloud Platform (GCP) |
| Storage | Google Cloud Storage (GCS) |
| Warehouse | BigQuery |
| Orchestration | Apache Airflow (Astro CLI, Docker) |
| Transformations | SQL (BigQuery) + Python |
| Visualization | Looker Studio |
| Source Control | GitHub |

---

## Project Structure

```
capitaledge-airflow/
├── dags/
│   └── capitaledge_pipeline.py       # Airflow DAG
├── include/
│   ├── scripts/
│   │   ├── extract.py                # API → GCS
│   │   └── load_to_bronze.py         # GCS → Bronze
│   └── sql/
│       ├── 01_create_schemas.sql     # One-time setup
│       ├── 02_create_bronze_tables.sql
│       ├── 03_transform_bronze_to_silver.sql
│       └── 04_transform_silver_to_gold.sql
├── Dockerfile
├── requirements.txt
└── README.md
```

---

## Pipeline Flow

The DAG runs daily and executes 4 tasks in sequence:

1. **`extract_to_gcs`** — Pulls daily prices (Twelve Data) and analyst recommendations (Finnhub) for the trading day. Handles weekends/holidays by falling back to the latest available trading day. Uploads JSONL files to GCS.

2. **`load_to_bronze`** — Loads GCS files into BigQuery Bronze tables. Uses idempotency check (skip-if-exists) for prices to prevent duplicates, and full-replace (`WRITE_TRUNCATE`) for the slowly-changing recommendations snapshot.

3. **`transform_bronze_to_silver`** — Rebuilds Silver tables from Bronze using `CREATE OR REPLACE TABLE`. Cleans column types, fills missing fields, and adds derived columns. Idempotent.

4. **`transform_silver_to_gold`** — Builds the final enriched Gold table. Performs an as-of join between price rows and the most recent recommendation snapshot valid on each date. Computes the `price_signal` (BUY/HOLD/SELL) based on a mean-reversion threshold.

---

## Key Design Decisions

**Two sources, not three.** The capstone suggested 3+ sources. Using two (Twelve Data for OHLCV prices, Finnhub for analyst recommendations) keeps the scope tight while still demonstrating multi-source joins.

**Single ticker (AAPL).** Scaling to multiple tickers is trivially a loop, but adds complexity without changing the architecture. AAPL was chosen for liquidity and analyst coverage.

**Three idempotency patterns** to match each data shape:
- Backfill: skip-if-rows-exist-in-range (one-time historical load)
- Daily incremental: skip-if-date-exists (closed trading days are immutable)
- Recommendations: full replace (snapshot data, always want freshest)

**`CREATE OR REPLACE TABLE` for Silver and Gold** instead of `INSERT INTO`. Makes the transforms truly idempotent — Airflow can re-run them safely.

**As-of join in Gold.** BigQuery doesn't allow correlated subqueries in JOIN conditions. Implemented using a 2-step pattern: helper table with `MAX(period)` aggregation, then joined back to recommendations.

**GCP over Azure.** The capstone recommended Azure, but the architectural patterns are cloud-agnostic. GCP was chosen because Looker Studio is native to BigQuery and provides seamless analytics at low cost for this workload size.

---

## How to Run

### Prerequisites
- Docker Desktop installed and running
- Astro CLI installed
- GCP project with BigQuery, Cloud Storage, and IAM API enabled
- Service account with: BigQuery Data Editor, BigQuery Job User, Storage Object Admin
- API keys for [Twelve Data](https://twelvedata.com/) and [Finnhub](https://finnhub.io/)

### Setup

1. Clone the repo:
   ```bash
   git clone <repo-url>
   cd capitaledge-airflow
   ```

2. Place credentials in `include/`:
   - `gcp-key.json` — GCP service account key
   - `.env` — API keys and GCP path:
     ```
     TWELVE_DATA_KEY=your_key
     FINNHUB_KEY=your_key
     GOOGLE_APPLICATION_CREDENTIALS=/usr/local/airflow/include/gcp-key.json
     ```

3. Initialize warehouse (one-time):
   - Run `01_create_schemas.sql` and `02_create_bronze_tables.sql` in BigQuery

4. Start Airflow:
   ```bash
   astro dev start
   ```

5. In Airflow UI (http://localhost:8080, admin/admin):
   - Set up `google_cloud_default` connection (Connection Type: Google Cloud, Keyfile Path: `/usr/local/airflow/include/gcp-key.json`)
   - Enable the `capitaledge_etl_pipeline` DAG
   - Trigger a run

### Schedule
Daily at midnight (`@daily`). Each run processes the previous trading day's data.

---

## Dashboard

The Looker Studio dashboard surfaces:
- **Latest Close** — most recent closing price
- **Average Close** — mean over the loaded date range
- **Price Signal** — BUY / HOLD / SELL based on mean-reversion logic
- **Price trend** — closing price over time
- **Analyst sentiment** — stacked bar of buy/hold/sell ratings by month

🔗 **[View Live Dashboard →](https://datastudio.google.com/s/qgS4ZTqYT8U)**

*Public link — anyone with the URL can view. Built in Looker Studio, sources Gold table directly from BigQuery.*

---

## Author

Martin Ajo  
CapitalEdge Analytics ETL — 10Alytics Capstone Project, 2026
