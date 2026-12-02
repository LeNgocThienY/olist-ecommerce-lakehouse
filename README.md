# Global E-commerce Lakehouse

[![CI](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11-blue)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4)
![License](https://img.shields.io/badge/license-MIT-green)

**English** | [Tiếng Việt](README.vi.md)

A batch data pipeline that turns raw e-commerce order files into an analytics-ready lakehouse with PySpark and Delta Lake. New monthly files are loaded **incrementally**: orders are upserted with `MERGE`, customer history is kept as **SCD Type 2**, and invalid rows go to a **quarantine** table instead of breaking the run. Every run is idempotent, logged, and validated before it is considered successful.

The Gold layer serves a star schema, 13 business marts (including RFM segmentation and cohort retention), a Streamlit dashboard, MongoDB collections and a Spark Thrift Server endpoint for BI tools.

## Architecture

```mermaid
flowchart LR
    SRC["CSV files<br/>initial load + monthly batches"] --> BR[("Bronze<br/>raw rows + batch metadata")]
    BR --> DQ{"Row-level<br/>quality rules"}
    DQ -- invalid --> QT[("Quarantine<br/>with failure reasons")]
    DQ -- valid --> SV[("Silver orders<br/>MERGE on Order_ID")]
    SV --> ST[("Gold star schema<br/>fact_sales + 7 dimensions<br/>dim_customer = SCD2")]
    SV --> MT[("Gold marts<br/>sales · RFM · cohorts")]
    ST --> IC{"Integrity checks"}
    MT --> DB["Streamlit dashboard"]
    MT --> MG["MongoDB"]
    ST --> TS["Spark Thrift Server<br/>Power BI / JDBC"]
    IC --> OPS[("ops: pipeline_runs, dq_results")]
```

| Layer | Tables | Write pattern |
|---|---|---|
| Bronze | `bronze/orders` | Append. Every column kept as a string, plus `_batch_id`, `_source_file`, `_ingested_at` |
| Silver | `silver/orders`, `silver/orders_quarantine` | Typed and enriched, `MERGE` on `Order_ID`; failing rows appended to quarantine |
| Gold | `fact_sales`, `dim_customer` | `MERGE` (fact on `Order_ID`, customer as SCD Type 2) |
| Gold | `dim_product`, `dim_location`, `dim_payment`, `dim_shipping`, `dim_order_status`, `dim_date`, 13 `mart_*` tables | Rebuilt each run from Silver |
| Ops | `pipeline_runs`, `dq_results` | Append, one row per run / check |

## Highlights

- **Incremental loads.** Each source file is a batch. Silver and `fact_sales` are updated with Delta `MERGE`, so late status changes (e.g. *Processing → Delivered*) update existing orders instead of duplicating them.
- **SCD Type 2 customer dimension.** `Customer_Segment` changes create a new version with `valid_from` / `valid_to` / `is_current`, applied in a single `MERGE`. Facts use a point-in-time join, so each order is linked to the customer version that was valid on its order date.
- **Data quality and quarantine.** Ten declarative row rules (nulls, ranges, allowed statuses, `revenue = price × qty × (1 − discount)`). Bad rows are written to quarantine with the list of failed rules. After each run, eleven integrity checks run on the star schema, including fact/Silver row parity, key uniqueness, orphan foreign keys and one current version per customer. A failed check fails the run.
- **Idempotent and observable.** A batch that already succeeded is skipped. Every run is recorded in `pipeline_runs` (rows in / merged / quarantined, duration, status, error).
- **Stable surrogate keys.** Dimension keys are `xxhash64` hashes of the natural key, so they do not change between runs and facts can be merged without re-keying.
- **Delta Lake features.** Schema enforcement, transaction history and time travel are available from the CLI (`history`, `time-travel`).
- **Customer analytics.** RFM scores (1–5, percentile-based) mapped to seven segments, plus monthly cohort retention.
- **Reproducible.** Docker Compose runs the full demo with MongoDB and the dashboard, and GitHub Actions runs lint, 12 tests and the end-to-end demo on every push.

## Dashboard

| Sales | Customers | Pipeline & data quality |
|---|---|---|
| ![Sales](docs/images/dashboard_1.png) | ![Customers](docs/images/dashboard_2.png) | ![Ops](docs/images/dashboard_3.png) |

## Quick start

### Docker (recommended)

```bash
docker compose up --build
```

This loads the initial dataset, generates two monthly batches (January and February 2025), processes them incrementally and publishes the marts to MongoDB. The dashboard is then available at http://localhost:8501.

### Local

Requires Python 3.10 or 3.11 and Java 17 or newer.

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
make install
make demo          # initial load -> 2 generated batches -> incremental load
make dashboard     # http://localhost:8501
make test
```

Without `make`:

```bash
python -m lakehouse run --full-refresh --input data/raw/EcommerceSalesDataset.csv
python scripts/generate_batch.py --month 2025-01
python -m lakehouse run --input data/incoming/orders_2025_01.csv
```

Example output:

```
[initial] EcommerceSalesDataset: 10000 landed, 10000 merged, 0 quarantined, silver now 10000 orders
[incremental] orders_2025_01: 285 landed, 280 merged, 5 quarantined, silver now 10250 orders
[incremental] orders_2025_02: 285 landed, 280 merged, 5 quarantined, silver now 10500 orders
```

## CLI

| Command | Purpose |
|---|---|
| `python -m lakehouse run --input FILE [FILE ...]` | Process files in order. Options: `--full-refresh`, `--force`, `--batch-id` |
| `python -m lakehouse history --table silver_orders` | Show the Delta transaction log (`WRITE`, `MERGE`, row metrics) |
| `python -m lakehouse time-travel --table silver_orders --version 0` | Compare an old version with the latest |
| `python -m lakehouse export-mongo` | Publish Gold marts to MongoDB |
| `python scripts/start_thrift_server.py` | Serve registered Gold tables over JDBC/ODBC |

Settings live in `config/local.yaml`. `config/hdfs.yaml` writes to HDFS and registers the Gold tables in the Hive metastore for the Thrift Server. `LAKEHOUSE_BASE_PATH`, `MONGO_URI` and `MONGO_ENABLED` override the file.

## Batch generator

`scripts/generate_batch.py` simulates a new month of source data to exercise every path of the pipeline:

| Content | Exercises |
|---|---|
| ~250 new orders, 70% from returning customers | Silver `MERGE` (insert), fact `MERGE` |
| Segment upgrades for some returning customers | SCD Type 2 versioning |
| 30 older *Processing* orders with a final status | Silver `MERGE` (update) |
| 5 broken rows (negative quantity, invalid date, unknown status, wrong revenue, missing customer) | Quality rules and quarantine |

## Project structure

```
├── config/                  # YAML settings (local, HDFS)
├── data/raw/                # Source dataset (10,000 orders, 2021-2024)
├── src/lakehouse/
│   ├── bronze.py            # Ingestion with batch metadata
│   ├── silver.py            # Typing, cleaning, enrichment
│   ├── quality.py           # Row rules, quarantine, Gold integrity checks
│   ├── gold/
│   │   ├── dimensions.py    # Dimensions + SCD Type 2 customer MERGE
│   │   ├── facts.py         # Point-in-time fact build + MERGE
│   │   ├── marts.py         # Business marts
│   │   └── customer_analytics.py  # RFM and cohort retention
│   ├── pipeline.py          # Run orchestration, idempotency, run log
│   ├── mongo_export.py
│   └── cli.py
├── scripts/                 # Batch generator, Thrift Server launcher
├── dashboard/app.py         # Streamlit (reads Delta via delta-rs, no Spark)
├── tests/                   # pytest: transforms, rules, SCD2, analytics, end-to-end
├── Dockerfile, docker-compose.yml, Makefile
└── .github/workflows/ci.yml
```

## Dataset

`data/raw/EcommerceSalesDataset.csv` is a synthetic dataset of 10,000 orders (January 2021 to December 2024) across 4 regions, 18 countries, 70 products and 5,348 customers, with 26 columns covering customer, product, pricing, shipping, payment and order status.

## License

[MIT](LICENSE)
