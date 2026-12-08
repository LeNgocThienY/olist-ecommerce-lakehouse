# Olist E-commerce Lakehouse

[![CI](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11-blue)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4)
![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE)

Batch pipeline that loads monthly extracts of the [Olist e-commerce dataset](https://github.com/olist/work-at-olist-data) (≈100k real orders, 8 tables) into a Delta Lake lakehouse with PySpark, checks data quality, and runs on a monthly Airflow schedule.

**English** · [Tiếng Việt](README.vi.md) · **[Live dashboard](https://olist-lakehouse-demo.streamlit.app)**

![Dashboard](.github/assets/dashboard.gif)

## Overview

**Problem.** Olist's orders keep changing status for weeks, reviews arrive late, every order gets a new customer id and some rows break business rules. A one-off load is easy; keeping the analytics model correct as new months arrive is the real job.

**Solution.** Each monthly extract goes through Bronze → Silver → Gold Delta tables with `MERGE`: changed orders are updated, bad rows are quarantined with the reason, Gold is recomputed only for what changed, and every load is checked before it counts.

## Key results

- **92% fewer rows written** per monthly load than a full rebuild (7 rows instead of 212,091 for the last month), with a test proving both give identical tables
- **11 monthly loads, 99,441 orders, no failed load**: 20 row rules and 14 integrity checks on every load, SCD Type 2 customer history
- **Monthly Airflow backfill** of 10 months with no failed task; re-running a month is safe (idempotent loads)
- **Insight:** orders delivered 8+ days late average **1.7 stars** vs 4.3 for early ones

## Architecture

```mermaid
flowchart LR
    SRC["Monthly extracts<br/>8 CSV files each"] --> BR[("Bronze<br/>raw strings + batch metadata")]
    BR --> DQ{"20 row rules<br/>error / warn"}
    DQ -- error --> QT[("Quarantine<br/>row + failed rules")]
    DQ -- valid --> SV[("Silver<br/>8 typed tables, MERGE on business keys")]
    SV --> DIM[("Dimensions<br/>customer = SCD2")]
    SV --> FCT[("fact_orders / fact_order_items<br/>partitioned by month, MERGE")]
    DIM --> FCT
    FCT --> MT[("Marts<br/>monthly: replaceWhere · all-time: rebuilt")]
    FCT --> IC{"14 integrity checks"}
    IC --> OPS[("ops: pipeline_runs, dq_results")]
    MT --> DB["Streamlit"]
    MT --> MG["MongoDB"]
    FCT --> TS["Thrift Server<br/>Power BI / JDBC"]
    AF(["Airflow<br/>monthly, catchup"]) -.-> SRC
```

## Quick start

```bash
git clone https://github.com/LeNgocThienY/global-ecommerce-lakehouse.git
cd global-ecommerce-lakehouse
docker compose up --build        # loads all months (~15 min), dashboard on http://localhost:8501
```

## Details

<details>
<summary><b>Problem in detail</b></summary>

Olist is a Brazilian marketplace. Its public dataset holds about 100k real orders (2016–2018) spread over 8 tables: orders, order items, customers, payments, reviews, products, sellers and a category translation.

The data arrives with the usual problems of a real source:
- an order keeps changing status for weeks after it is placed, and its review arrives after delivery;
- every order gets a new customer id, so the same person appears under many ids;
- some rows break business rules (missing categories, payments that do not add up, delivered orders without a delivery date).

The goal is a pipeline that loads new data every month and keeps an analytics model correct as it does:
1. load each monthly extract **incrementally**, updating changed orders instead of duplicating them;
2. **validate** every row and keep bad rows aside with the reason;
3. model the data as a **star schema** that keeps customer history;
4. **schedule** the monthly loads and make re-runs safe;
5. **serve** the results to a dashboard, MongoDB and BI tools.

</details>

<details>
<summary><b>Data layers</b></summary>

| Layer | Content | How it is written |
|---|---|---|
| Bronze | Raw rows of each extract as strings, plus `_batch_id`, `_source_file`, `_ingested_at` | Append, partitioned by batch |
| Silver | 8 typed and de-duplicated tables; rows failing an error rule go to `silver/_quarantine` | `MERGE` on business keys |
| Gold | `fact_orders`, `fact_order_items`, `dim_customer` (SCD2), `dim_product`, `dim_seller`, `dim_date`, 9 marts | Facts: `MERGE` on the touched months; monthly marts: `replaceWhere`; all-time marts: rebuilt |
| Ops | `pipeline_runs` (one row per run, with timings) and `dq_results` (one row per check) | Append |

</details>

<details>
<summary><b>Star schema</b></summary>

```mermaid
erDiagram
    fact_orders }o--|| dim_customer : "customer_key (version valid on order date)"
    fact_orders }o--|| dim_date : date_key
    fact_order_items }o--|| fact_orders : order_id
    fact_order_items }o--|| dim_product : product_key
    fact_order_items }o--|| dim_seller : seller_key
    fact_order_items }o--|| dim_customer : customer_key
    fact_order_items }o--|| dim_date : date_key

    fact_orders {
        string order_id PK
        date order_month "partition"
        string order_status
        double items_value
        double freight_value
        double payment_value
        double delivery_days
        double delay_days
        boolean is_late
        double review_score
    }
    fact_order_items {
        string order_id PK
        int order_item_id PK
        date order_month "partition"
        double price
        double freight_value
    }
    dim_customer {
        bigint customer_key PK
        string customer_unique_id
        string zip_prefix
        string city
        string state
        date valid_from
        date valid_to
        boolean is_current
    }
    dim_product {
        bigint product_key PK
        string product_id
        string category
    }
    dim_seller {
        bigint seller_key PK
        string seller_id
        string state
    }
    dim_date {
        int date_key PK
        date full_date
    }
```

</details>

<details>
<summary><b>Benchmark: incremental vs full rebuild</b></summary>

Same code and data, only `gold.mode` differs (Spark local mode, 4 vCPUs). Incremental writes 92% fewer fact rows but is not faster at 100k orders, because Spark's fixed cost per query dominates: a full rebuild grows with the table, the incremental load with the batch.

| Batch | Orders touched | Months touched | Fact rows written, full | Fact rows written, incremental | Gold time, full | Gold time, incremental |
|---|---|---|---|---|---|---|
| 2017_12 | 45,430 | 15 | 96,664 | 96,664 | 35 s | 39 s |
| 2018_01 | 9,896 | 4 | 112,141 | 18,103 | 26 s | 37 s |
| 2018_02 | 10,119 | 6 | 126,541 | 17,791 | 30 s | 39 s |
| 2018_03 | 11,321 | 5 | 141,969 | 19,536 | 32 s | 40 s |
| 2018_04 | 10,928 | 6 | 156,883 | 18,903 | 33 s | 41 s |
| 2018_05 | 10,114 | 6 | 171,681 | 18,037 | 36 s | 40 s |
| 2018_06 | 8,705 | 5 | 184,926 | 15,782 | 34 s | 42 s |
| 2018_07 | 8,178 | 6 | 198,310 | 15,259 | 36 s | 39 s |
| 2018_08 | 9,070 | 5 | 212,070 | 16,303 | 36 s | 40 s |
| 2018_09 | 72 | 5 | 212,087 | 73 | 35 s | 41 s |
| 2018_10 | 7 | 4 | 212,091 | 7 | 48 s | 44 s |

</details>

<details>
<summary><b>Findings in the data</b></summary>

- Orders delivered 8+ days late average **1.7 stars** (79% of reviews at 1–2 stars), against 4.3 for orders delivered a week early.
- Late deliveries are regional: 4.5% in São Paulo, 12.1% in Rio de Janeiro, 21.4% in Alagoas.
- 96,096 customers place 99,441 orders; only 3% ever order again.
- 610 products have no category and 312 orders have payments that differ from items + freight by more than 1 BRL; they are kept and flagged.

</details>

<details>
<summary><b>Project structure</b></summary>

| Path | Purpose |
|---|---|
| `src/lakehouse/config.py` | Reads `config/*.yaml` and environment overrides; maps table names to storage paths |
| `src/lakehouse/spark.py` | Builds the Spark session with Delta Lake enabled |
| `src/lakehouse/delta_io.py` | Helpers for Delta reads, overwrites, appends and `MERGE` |
| `src/lakehouse/bronze.py` | Reads the 8 CSV files of an extract as strings and appends them with batch metadata |
| `src/lakehouse/silver.py` | Types, cleans and de-duplicates each entity; defines business keys |
| `src/lakehouse/quality.py` | 20 row rules (error / warn), quarantine, 14 Gold integrity checks |
| `src/lakehouse/gold/dimensions.py` | Product, seller and date dimensions; SCD Type 2 customer dimension |
| `src/lakehouse/gold/facts.py` | `fact_orders` and `fact_order_items`, merged only for the affected orders and months |
| `src/lakehouse/gold/marts.py` | Monthly marts (refreshed per month) and all-time marts |
| `src/lakehouse/gold/customer_analytics.py` | RFM segmentation and cohort retention |
| `src/lakehouse/pipeline.py` | Runs one batch through all layers; idempotency; run log |
| `src/lakehouse/mongo_export.py` | Publishes the marts to MongoDB |
| `src/lakehouse/cli.py` | Command line: `run`, `history`, `time-travel`, `optimize`, `export-mongo` |
| `scripts/prepare_olist.py` | Downloads Olist and cuts it into monthly extracts in `data/batches/` |
| `scripts/demo.sh` | Prepares the data and loads every extract (used by Docker) |
| `scripts/benchmark.py` | Loads all extracts in incremental and in full mode and compares them |
| `scripts/export_dashboard_snapshot.py` | Copies the Gold marts into `dashboard/snapshot/` for the online demo |
| `scripts/start_thrift_server.py` | Starts a Spark Thrift Server for BI tools (JDBC/ODBC) |
| `airflow/dags/olist_lakehouse.py` | Monthly DAG: wait for the extract, load, publish to MongoDB, optimize |
| `airflow/Dockerfile` | Airflow image with Java and the pipeline installed |
| `dashboard/app.py` | Streamlit dashboard (sales, delivery and reviews, customers, pipeline and data quality) |
| `dashboard/snapshot/` | 3 MB copy of the Gold marts, used when no local lakehouse exists |
| `config/local.yaml`, `config/hdfs.yaml` | Settings for a local run and for HDFS with a Hive metastore |
| `tests/` | 16 pytest tests: typing and quality rules, SCD2, facts, RFM, data replay, end-to-end runs |
| `Dockerfile`, `docker-compose.yml` | Pipeline, dashboard, MongoDB and (optional) Airflow containers |
| `Makefile` | Shortcuts: `install`, `data`, `demo`, `dashboard`, `test`, `lint`, `benchmark` |

</details>

<details>
<summary><b>Run each part step by step</b></summary>

Two options: **Docker** (nothing else to install) or **local Python** (Python 3.10/3.11 and Java 17+).

#### 1. Everything with Docker

```bash
git clone https://github.com/LeNgocThienY/global-ecommerce-lakehouse.git
cd global-ecommerce-lakehouse
docker compose up --build
```

This downloads the data, loads all 11 months (about 15 minutes), publishes the marts to MongoDB and starts the dashboard on http://localhost:8501. Stop with `Ctrl+C`, then `docker compose down`.

#### 2. Local setup

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
make install                       # or: pip install -r requirements.txt -e ".[dev]"
```

#### 3. Prepare the data

```bash
python scripts/prepare_olist.py    # downloads Olist (~64 MB) into data/raw/, writes data/batches/2017_12 ... 2018_10
```

#### 4. Run the pipeline

```bash
python -m lakehouse run --batch data/batches/2017_12    # history load
python -m lakehouse run --batch data/batches/2018_01    # one monthly load
python -m lakehouse run --batch data/batches/2018_*     # remaining months in order; loaded ones are skipped (bash glob; in PowerShell list the folders)
```

Each run prints the rows landed, merged and quarantined, and the time of each layer. Tables are written to `lakehouse/`. `--force` reloads a batch, `--full-refresh` starts from empty tables.

#### 5. Inspect the Delta tables

```bash
python -m lakehouse history --table fact_orders                    # one version per load, with MERGE metrics
python -m lakehouse time-travel --table silver_orders --version 0  # order statuses then vs now
python -m lakehouse optimize                                       # compact and Z-order the facts
```

#### 6. Dashboard

```bash
streamlit run dashboard/app.py     # http://localhost:8501
```

It reads `lakehouse/` if a run exists, otherwise the snapshot in `dashboard/snapshot/`. Online version: https://olist-lakehouse-demo.streamlit.app.

#### 7. MongoDB

```bash
docker compose up -d mongo                                  # or any MongoDB on localhost:27017
python -m lakehouse export-mongo                            # writes 9 collections to the "ecommerce" database
docker compose exec mongo mongosh ecommerce --eval "db.getCollectionNames()"
```

#### 8. Airflow

```bash
docker compose --profile airflow up --build airflow mongo
```

Open http://localhost:8080 (user `admin`, password printed in the log as `Login with username: admin  password: ...`). The DAG `olist_lakehouse_monthly` backfills January to October 2018, one month at a time. Delete `lakehouse/` first to watch it load from scratch.

#### 9. Tests and lint

```bash
make test     # pytest, about 5 minutes (Spark)
make lint     # ruff check + format check
```

#### 10. Benchmark

```bash
make benchmark    # loads everything twice (incremental and full), about 30 minutes, prints the table above
```

#### 11. BI tools (optional)

With HDFS on `localhost:9000`, run the pipeline with `--config config/hdfs.yaml` (it registers the Gold tables in a Hive metastore), then `python scripts/start_thrift_server.py` and connect Power BI or DBeaver to `localhost:10001`.

**Settings** are in `config/local.yaml`. `gold.mode: full` switches to full rebuilds; `LAKEHOUSE_BASE_PATH`, `GOLD_MODE`, `MONGO_URI` and `MONGO_ENABLED` override the file.

</details>

<details>
<summary><b>Airflow</b></summary>

![Airflow](.github/assets/airflow.gif)

```bash
docker compose --profile airflow up --build airflow mongo
```

Open http://localhost:8080 (user `admin`, password printed in the log as `Login with username: admin  password: ...`). The DAG `olist_lakehouse_monthly` backfills January to October 2018, one month at a time. Delete `lakehouse/` first to watch it load from scratch.

</details>

<details>
<summary><b>Limitations</b></summary>

- Runs on a single machine (Spark local mode).
- All-time marts (RFM, cohorts, sellers) are still rebuilt on every load.
- Monthly extracts are replayed from a snapshot, so intermediate order statuses are not available.

</details>

## Tech stack

PySpark 3.5 · Delta Lake 3.2 · Apache Airflow 2.10 · Streamlit · delta-rs · MongoDB · Docker Compose · pytest · ruff · GitHub Actions

## Data and license

Olist Brazilian E-commerce Public Dataset ([olist/work-at-olist-data](https://github.com/olist/work-at-olist-data)), published under [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). It is downloaded at run time; `dashboard/snapshot` keeps a 3 MB copy of the Gold marts and run logs for the online demo.

Code: [MIT](LICENSE).
