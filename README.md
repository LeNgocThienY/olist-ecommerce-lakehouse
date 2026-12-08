# Olist E-commerce Lakehouse

A monthly batch pipeline that loads 100k real orders from a Brazilian marketplace into a tested star schema for sales and delivery analysis.

[![CI](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Spark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2-00ADD4)
![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE?logo=apacheairflow&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-7-47A248?logo=mongodb&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-1.40-FF4B4B?logo=streamlit&logoColor=white)
![Docker](https://img.shields.io/badge/Docker_Compose-2496ED?logo=docker&logoColor=white)

[**Live dashboard**](https://olist-lakehouse-demo.streamlit.app) · [Tiếng Việt](README.vi.md)

<img src=".github/assets/architecture.png" alt="Architecture" width="100%">

## Contents

- [Problem](#problem)
- [Results](#results)
- [Data model](#data-model)
- [Design decisions](#design-decisions)
- [Quick start](#quick-start)
- [How to run each part](#how-to-run-each-part)
- [Testing](#testing)
- [Project structure](#project-structure)
- [Limitations and next steps](#limitations-and-next-steps)

## Problem

[Olist](https://github.com/olist/work-at-olist-data) publishes about 100k orders from 2016 to 2018 in 8 tables. This project replays them as 11 monthly extracts and loads each extract as it arrives.

- **Source:** 8 CSV files per month, covering orders, items, payments, reviews, customers, products, sellers, and categories.
- **Consumers:** A Streamlit dashboard, SQL and BI tools, and applications that read MongoDB.
- **Goal:** Keep the analytics tables correct while the source data keeps changing.

| Source behavior | Pipeline response |
|---|---|
| Orders change status for weeks, and reviews arrive after delivery. | Delta `MERGE` updates each order in place, and Gold recomputes only the affected months. |
| Each order gets a new customer ID, and customers can move. | Customers are keyed by `customer_unique_id`, and address history is kept as SCD Type 2. |
| Some rows break business rules. | 20 row rules send errors to a quarantine table and log warnings. |

## Results

### Pipeline

| Capability | Evidence |
|---|---|
| Loads every monthly extract. | 11 of 11 loads succeeded, with 99,441 orders in total. |
| Keeps bad rows out of analytics. | Every row passes 20 rules. Warnings are logged, for example 610 products without a category. |
| Keeps the star schema consistent. | All 14 integrity checks pass after each load. |
| Rewrites only what changed. | The last load changed 7 orders and wrote 7 fact rows. |
| Makes reruns safe. | Finished months are skipped, and `--force` reloads a month without duplicates. |
| Keeps customer address history. | 223 customers moved, and `dim_customer` holds 96,326 versions. |
| Runs on a schedule. | The Airflow backfill loaded January to October 2018 with no failed task. |

### Delivery delay and review score

| Delivery vs promised date | Orders | Avg review | 1–2 star reviews |
|---|---:|---:|---:|
| 7+ days early | 75,770 | 4.31 | 9.0% |
| 0–7 days early | 13,681 | 4.17 | 10.7% |
| 1–3 days late | 1,850 | 3.29 | 32.2% |
| 4–7 days late | 1,749 | 2.10 | 67.6% |
| 8+ days late | 2,780 | 1.70 | 79.2% |

On-time orders average above 4 stars. From 4 days late, most reviews drop to 1 or 2 stars.

<img src=".github/assets/dashboard.gif" alt="Dashboard" width="100%">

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

## Data model

| Layer | Content | Write mode |
|---|---|---|
| Bronze | Raw rows of each extract as strings, with batch ID, source file, and load time. | Append, partitioned by batch. |
| Silver | 8 typed and de-duplicated tables. Rows that fail an error rule go to `silver/_quarantine`. | `MERGE` on business keys. |
| Gold | Star schema and marts. | `MERGE` on the touched months for facts, `replaceWhere` for monthly marts. |
| Ops | `pipeline_runs` with one row per run, and `dq_results` with one row per check. | Append. |

| Gold table | One row per | Key |
|---|---|---|
| `fact_orders` | Order | `order_id`, partitioned by `order_month` |
| `fact_order_items` | Order line | `order_id`, `order_item_id` |
| `dim_customer` | Customer address version | `customer_key` |
| `dim_product`, `dim_seller`, `dim_date` | Product, seller, day | `product_key`, `seller_key`, `date_key` |
| 9 marts | Month, state, category, segment, or cohort | Read by the dashboard and MongoDB |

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

## Design decisions

- **Delta `MERGE` on business keys:** Orders are sent again when they change. `MERGE` updates them instead of adding duplicates.
- **Incremental Gold:** A monthly load touches about 10k orders. Gold recomputes only those orders and their months, and deletion vectors let `MERGE` write only the changed rows.
- **SCD Type 2 on customer address:** Olist creates a new `customer_id` for every order. Facts join to the address that was valid on the order date.
- **Quarantine instead of failure:** The load continues, and each rejected row is stored with the rule it broke so it can be fixed and reloaded.
- **Single-machine Spark:** 100k orders fit on one machine. `config/hdfs.yaml` runs the same code on HDFS with a Hive metastore.

## Quick start

You only need [Docker Desktop](https://www.docker.com/products/docker-desktop/).

```bash
git clone https://github.com/LeNgocThienY/global-ecommerce-lakehouse.git
cd global-ecommerce-lakehouse
docker compose up --build
```

This downloads the data, loads all 11 months in about 15 minutes, publishes the marts to MongoDB, and starts the dashboard at **http://localhost:8501**. To stop, press `Ctrl+C`, then run `docker compose down`.

## How to run each part

Local setup needs Python 3.10 or 3.11 and Java 17 or later.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
make install                     # or: pip install -r requirements.txt -e ".[dev]"
```

| Step | Command | Result |
|---|---|---|
| 1. Prepare data | `python scripts/prepare_olist.py` | Downloads Olist (64 MB) and writes 11 monthly folders to `data/batches/`. |
| 2. Load one month | `python -m lakehouse run --batch data/batches/2018_01` | Runs Bronze, Silver, and Gold into `lakehouse/` and prints rows and timings. |
| 3. Load all months | `python -m lakehouse run --batch data/batches/*` | Loads the months in order and skips finished ones. |
| 4. Table history | `python -m lakehouse history --table fact_orders` | Shows one Delta version per load, with `MERGE` metrics. |
| 5. Time travel | `python -m lakehouse time-travel --table silver_orders --version 0` | Compares order statuses in an old version with the latest. |
| 6. Dashboard | `streamlit run dashboard/app.py` | Opens the dashboard at http://localhost:8501. |
| 7. MongoDB | `docker compose up -d mongo`, then `python -m lakehouse export-mongo` | Writes 9 collections to the `ecommerce` database. |
| 8. Airflow | `docker compose --profile airflow up --build airflow mongo` | Opens Airflow at http://localhost:8080 and backfills the monthly DAG. |
| 9. Tests and lint | `make test`, `make lint` | Runs pytest in about 5 minutes, then ruff. |
| 10. Benchmark | `make benchmark` | Reports rows written and time per load. |

<details>
<summary><b>More options</b></summary>

- **Reload a month:** `--force` reloads a finished batch, and `--full-refresh` starts from empty tables.
- **PowerShell:** List the batch folders one by one instead of using `*`.
- **Airflow login:** The user is `admin`, and the password is printed in the container log. Delete `lakehouse/` first to watch the DAG load from scratch.
- **Settings:** Edit `config/local.yaml`. `LAKEHOUSE_BASE_PATH`, `GOLD_MODE`, `MONGO_URI`, and `MONGO_ENABLED` override it.
- **BI tools:** With HDFS on `localhost:9000`, run with `--config config/hdfs.yaml`, start `python scripts/start_thrift_server.py`, and connect Power BI or DBeaver to `localhost:10001`.

</details>

<details>
<summary><b>Airflow DAG</b></summary>

<img src=".github/assets/airflow.gif" alt="Airflow" width="100%">

</details>

## Testing

`make test` runs 16 pytest tests. [GitHub Actions](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml) runs them with lint on every push.

- **Silver and quality:** Typing, zip codes with leading zeros, duplicate keys, and quarantine versus warnings.
- **Gold:** SCD Type 2 versions, point-in-time customer keys, RFM segments, and cohort retention.
- **End to end:** An initial load, then a batch with late updates and a bad row. Incremental Gold must match a full rebuild, and `--force` must not create duplicates.
- **Real data in CI:** Each push downloads Olist and loads 3 extracts.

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

## Limitations and next steps

- **Single machine:** Spark runs in local mode. The next step is a cluster or a managed Spark service.
- **All-time marts:** RFM, cohort, and seller marts are rebuilt on every load. They could be updated incrementally like the monthly marts.
- **Replayed source:** The monthly extracts come from one snapshot, so intermediate order statuses are inferred from timestamps.

## License

- **Code:** [MIT](LICENSE).
- **Data:** [Olist Brazilian E-commerce Public Dataset](https://github.com/olist/work-at-olist-data), [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/), downloaded at run time. `dashboard/snapshot` keeps a 3 MB copy of the Gold tables for the online demo.
