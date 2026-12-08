# Olist E-commerce Lakehouse

**An incremental data lakehouse for 100k real Brazilian e-commerce orders**<br>
Monthly loads through Bronze, Silver and Gold Delta tables, with data quality checks, a star schema and an Airflow schedule.

[![CI](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Spark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2-00ADD4)
![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE?logo=apacheairflow&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-7-47A248?logo=mongodb&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-1.40-FF4B4B?logo=streamlit&logoColor=white)
![Docker](https://img.shields.io/badge/Docker_Compose-2496ED?logo=docker&logoColor=white)

[**Live dashboard**](https://olist-lakehouse-demo.streamlit.app) · [Quick start](#quick-start) · [Tiếng Việt](README.vi.md)

<img src=".github/assets/dashboard.gif" alt="Dashboard" width="100%">

<table>
  <tr>
    <td><h3>99,441</h3>orders loaded</td>
    <td><h3>11</h3>monthly loads</td>
    <td><h3>20</h3>row quality rules</td>
    <td><h3>14</h3>checks after each load</td>
    <td><h3>16</h3>automated tests</td>
  </tr>
</table>

## Contents

- [Problem](#problem)
- [Architecture](#architecture)
- [Results](#results)
- [Quick start](#quick-start)
- [How to run each part](#how-to-run-each-part)
- [Project structure](#project-structure)
- [Data model](#data-model)
- [Limitations](#limitations)

## Problem

[Olist](https://github.com/olist/work-at-olist-data) is a Brazilian marketplace that published about 100k real orders (2016–2018) in 8 tables. The goal is a pipeline that takes a new extract every month and keeps an analytics model correct. The data makes that harder in three ways:

| Challenge in the data | How the pipeline handles it |
|---|---|
| An order changes status for weeks, and its review arrives after delivery | Delta `MERGE` updates the order in place, and only the months it belongs to are rewritten in Gold |
| The same person gets a new customer id on every order, and can move | Customers are keyed by `customer_unique_id`, with address history kept as SCD Type 2 |
| Some rows break business rules (missing category, payments that do not add up) | 20 row rules: errors go to a quarantine table with the failed rule, warnings are logged |

## Architecture

<img src=".github/assets/architecture.png" alt="Architecture" width="100%">

| Tool | Why it is used |
|---|---|
| **PySpark + Delta Lake** | ACID tables on files, `MERGE` for updates, time travel to see earlier versions |
| **Apache Airflow** | Monthly schedule, backfill of past months, retries |
| **Streamlit** | Dashboard that reads the Gold tables directly (via delta-rs, no Spark needed) |
| **MongoDB** | Marts published as collections for applications |
| **Docker Compose** | The whole stack starts with one command |
| **pytest + GitHub Actions** | Unit tests and an end-to-end load of real data on every push |

## Results

**Pipeline**

| What the pipeline does | Evidence |
|---|---|
| Loads every monthly extract | 11 / 11 loads succeeded, 99,441 orders |
| Keeps bad rows out of analytics | 20 rules on every row; warnings logged (e.g. 610 products without a category) |
| Keeps the star schema consistent | 14 / 14 integrity checks pass after each load: row counts, unique keys, no orphan keys |
| Rewrites only what changed | Last load: 7 orders changed, 7 fact rows written |
| Makes re-runs safe | A finished month is skipped; `--force` reloads it without duplicates |
| Keeps customer address history | 223 customers moved; 96,326 versions in `dim_customer` (SCD Type 2) |
| Runs on a schedule | Airflow backfill Jan to Oct 2018: 10 / 10 months, no failed task |

**Delivery delay vs review score**

| Delivery vs promised date | Orders | Avg review | 1–2 star reviews |
|---|---:|---:|---:|
| 7+ days early | 75,770 | 4.31 | 9.0% |
| 0–7 days early | 13,681 | 4.17 | 10.7% |
| 1–3 days late | 1,850 | 3.29 | 32.2% |
| 4–7 days late | 1,749 | 2.10 | 67.6% |
| 8+ days late | 2,780 | 1.70 | 79.2% |

<table>
  <tr>
    <td width="50%"><img src=".github/assets/dashboard-sales.png" alt="Sales"><br><b>Sales</b>: revenue, orders, top states and categories</td>
    <td width="50%"><img src=".github/assets/dashboard-delivery.png" alt="Delivery and reviews"><br><b>Delivery & reviews</b>: review score by delivery delay</td>
  </tr>
  <tr>
    <td width="50%"><img src=".github/assets/dashboard-customers.png" alt="Customers"><br><b>Customers</b>: RFM segments and cohort retention</td>
    <td width="50%"><img src=".github/assets/dashboard-pipeline.png" alt="Pipeline runs"><br><b>Pipeline</b>: one row per load, with rows and timings</td>
  </tr>
</table>

## Quick start

Requires only [Docker Desktop](https://www.docker.com/products/docker-desktop/).

```bash
git clone https://github.com/LeNgocThienY/global-ecommerce-lakehouse.git
cd global-ecommerce-lakehouse
docker compose up --build
```

This downloads the data, loads all 11 months (about 15 minutes), publishes the marts to MongoDB and opens the dashboard on **http://localhost:8501**. Stop with `Ctrl+C`, then `docker compose down`.

## How to run each part

Local setup (Python 3.10/3.11 and Java 17+):

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
make install                     # or: pip install -r requirements.txt -e ".[dev]"
```

| Part | Command | Result |
|---|---|---|
| 1. Prepare data | `python scripts/prepare_olist.py` | Downloads Olist (~64 MB) and writes `data/batches/2017_12` … `2018_10` |
| 2. Load one month | `python -m lakehouse run --batch data/batches/2018_01` | Bronze → Silver → Gold in `lakehouse/`, prints rows and timings |
| 3. Load all months | `python -m lakehouse run --batch data/batches/*` | Loads in order; finished months are skipped |
| 4. Table history | `python -m lakehouse history --table fact_orders` | One Delta version per load, with `MERGE` metrics |
| 5. Time travel | `python -m lakehouse time-travel --table silver_orders --version 0` | Order statuses then vs now |
| 6. Dashboard | `streamlit run dashboard/app.py` | http://localhost:8501 |
| 7. MongoDB | `docker compose up -d mongo` then `python -m lakehouse export-mongo` | 9 collections in the `ecommerce` database |
| 8. Airflow | `docker compose --profile airflow up --build airflow mongo` | http://localhost:8080, monthly DAG with backfill |
| 9. Tests / lint | `make test` · `make lint` | pytest (about 5 minutes) · ruff |
| 10. Benchmark | `make benchmark` | Rows written and time per load |

<details>
<summary><b>More options</b></summary>

- `--force` reloads a finished batch; `--full-refresh` starts from empty tables.
- In PowerShell, list batch folders one by one instead of using `*`.
- Airflow login: user `admin`, password printed in the log as `Login with username: admin  password: ...`. Delete `lakehouse/` first to watch the DAG load from scratch.
- Settings are in `config/local.yaml`. `LAKEHOUSE_BASE_PATH`, `GOLD_MODE`, `MONGO_URI` and `MONGO_ENABLED` override the file.
- BI tools: with HDFS on `localhost:9000`, run with `--config config/hdfs.yaml` (registers the Gold tables in a Hive metastore), then `python scripts/start_thrift_server.py` and connect Power BI or DBeaver to `localhost:10001`.

</details>

<details>
<summary><b>Airflow DAG</b></summary>

<img src=".github/assets/airflow.gif" alt="Airflow" width="100%">

</details>

## Project structure

```text
global-ecommerce-lakehouse/
├── src/lakehouse/
│   ├── bronze.py              # read the 8 CSV files of an extract, append with batch metadata
│   ├── silver.py              # type, clean and de-duplicate each entity, MERGE on business keys
│   ├── quality.py             # 20 row rules, quarantine, 14 Gold integrity checks
│   ├── gold/
│   │   ├── dimensions.py      # product, seller, date, SCD Type 2 customer
│   │   ├── facts.py           # fact_orders, fact_order_items (only affected months)
│   │   ├── marts.py           # monthly and all-time marts
│   │   └── customer_analytics.py   # RFM segments, cohort retention
│   ├── pipeline.py            # one batch through all layers, run log, idempotency
│   ├── mongo_export.py        # publish marts to MongoDB
│   ├── cli.py                 # run, history, time-travel, optimize, export-mongo
│   └── config.py, spark.py, delta_io.py   # settings, Spark session, Delta helpers
├── airflow/
│   ├── dags/olist_lakehouse.py  # monthly DAG: wait → load → MongoDB → optimize
│   └── Dockerfile
├── dashboard/
│   ├── app.py                 # Streamlit dashboard (4 tabs)
│   └── snapshot/              # 3 MB copy of the Gold tables for the online demo
├── scripts/
│   ├── prepare_olist.py       # download Olist, cut into monthly extracts
│   ├── demo.sh                # prepare + load all months (used by Docker)
│   ├── benchmark.py           # rows written and time per load
│   ├── export_dashboard_snapshot.py
│   └── start_thrift_server.py # JDBC/ODBC endpoint for BI tools
├── config/                    # local.yaml, hdfs.yaml
├── tests/                     # 16 pytest tests, incl. end-to-end loads
├── docker-compose.yml, Dockerfile, Makefile
└── .github/workflows/ci.yml   # lint, tests, end-to-end run on real data
```

## Data model

| Layer | Tables | Write mode |
|---|---|---|
| **Bronze** | Raw rows of each extract as strings, plus `_batch_id`, `_source_file`, `_ingested_at` | Append, partitioned by batch |
| **Silver** | 8 typed tables; rows failing an error rule go to `silver/_quarantine` | `MERGE` on business keys |
| **Gold** | `fact_orders`, `fact_order_items`, `dim_customer` (SCD2), `dim_product`, `dim_seller`, `dim_date`, 9 marts | Facts: `MERGE` on touched months · monthly marts: `replaceWhere` |
| **Ops** | `pipeline_runs`, `dq_results` | Append |

<details>
<summary><b>Star schema</b></summary>

```mermaid
erDiagram
    fact_orders }o--|| dim_customer : "customer_key (version valid on order date)"
    fact_orders }o--|| dim_date : date_key
    fact_order_items }o--|| fact_orders : order_id
    fact_order_items }o--|| dim_product : product_key
    fact_order_items }o--|| dim_seller : seller_key

    fact_orders {
        string order_id PK
        date order_month "partition"
        string order_status
        double payment_value
        double delivery_days
        double delay_days
        boolean is_late
        double review_score
    }
    fact_order_items {
        string order_id PK
        int order_item_id PK
        double price
        double freight_value
    }
    dim_customer {
        bigint customer_key PK
        string customer_unique_id
        string city
        string state
        date valid_from
        date valid_to
        boolean is_current
    }
    dim_product {
        bigint product_key PK
        string category
    }
    dim_seller {
        bigint seller_key PK
        string state
    }
    dim_date {
        int date_key PK
        date full_date
    }
```

</details>

<details>
<summary><b>Rows written per load</b></summary>

`make benchmark`, Spark local mode, 4 vCPUs.

| Batch | Orders touched | Months touched | Fact rows written | Gold time |
|---|---:|---:|---:|---:|
| 2017_12 (history) | 45,430 | 15 | 96,664 | 39 s |
| 2018_01 | 9,896 | 4 | 18,103 | 37 s |
| 2018_02 | 10,119 | 6 | 17,791 | 39 s |
| 2018_03 | 11,321 | 5 | 19,536 | 40 s |
| 2018_04 | 10,928 | 6 | 18,903 | 41 s |
| 2018_05 | 10,114 | 6 | 18,037 | 40 s |
| 2018_06 | 8,705 | 5 | 15,782 | 42 s |
| 2018_07 | 8,178 | 6 | 15,259 | 39 s |
| 2018_08 | 9,070 | 5 | 16,303 | 40 s |
| 2018_09 | 72 | 5 | 73 | 41 s |
| 2018_10 | 7 | 4 | 7 | 44 s |

</details>

## Limitations

- Runs on a single machine (Spark local mode).
- All-time marts (RFM, cohorts, sellers) are rebuilt on every load.
- Monthly extracts are replayed from one snapshot, so intermediate order statuses are not available.

## License

Code: [MIT](LICENSE). Data: [Olist Brazilian E-commerce Public Dataset](https://github.com/olist/work-at-olist-data), [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/), downloaded at run time; `dashboard/snapshot` keeps a 3 MB copy of the Gold tables for the online demo.
