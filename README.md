# Olist E-commerce Lakehouse

[![CI](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11-blue)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4)
![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE)

**English** | [Tiếng Việt](README.vi.md)

A batch data pipeline that turns the [Olist Brazilian e-commerce dataset](https://github.com/olist/work-at-olist-data) (≈100k real orders, 8 source tables) into an analytics-ready lakehouse. Monthly extracts are loaded incrementally through Bronze, Silver and Gold Delta tables with PySpark, checked for data quality, scheduled with Airflow and served to a Streamlit dashboard and MongoDB.

**[Live dashboard](https://olist-lakehouse-demo.streamlit.app)**

![Dashboard](docs/images/dashboard.gif)

## Highlights

- **Incremental loads.** Each monthly extract is merged into Delta tables with `MERGE`: status updates of older orders and late reviews replace rows instead of duplicating them. Gold is recomputed only for the orders and months a batch touched.
- **Data quality.** 20 row rules with two severities (errors go to a quarantine table with the reasons, warnings are counted) and 14 integrity checks on the star schema after every load.
- **Dimensional model.** Order and order-item facts partitioned by month, and an SCD Type 2 customer dimension joined to orders at the order date.
- **Idempotent and observable.** A batch that already succeeded is skipped; every run is logged with row counts and stage timings.
- **Orchestration.** A monthly Airflow DAG backfills the extracts in order, then publishes marts to MongoDB and compacts the facts.
- **Tested.** 16 pytest tests, including one that checks incremental and full rebuilds produce identical Gold tables; CI runs lint, tests and a load of real data on every push.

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

<details>
<summary>Star schema</summary>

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

Design choices are explained in [docs/design-decisions.md](docs/design-decisions.md).

## Results

**Incremental vs full rebuild** (`scripts/benchmark.py`, same code and data, Spark local mode on 4 vCPUs):

- Over 10 monthly loads, incremental Gold writes **92% fewer fact rows** (139,794 vs 1,728,699); the last extract updates 7 orders and writes 7 rows instead of 212,091.
- At 100k orders it is not faster (≈40 s vs ≈35 s of Gold time per batch): Spark's fixed cost per query dominates. A full rebuild grows with the table, the incremental load with the batch.

<details>
<summary>Per-batch numbers</summary>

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

**Findings in the data:**

- Orders delivered 8+ days late average **1.7 stars** (79% of reviews at 1–2 stars) against 4.3 for orders delivered a week early.
- Late deliveries are regional: 4.5% in São Paulo, 12.1% in Rio de Janeiro, 21.4% in Alagoas.
- 96,096 customers place 99,441 orders; only 3% ever order again.

## Tech stack

| Area | Tools |
|---|---|
| Processing | PySpark 3.5, Delta Lake 3.2 (MERGE, deletion vectors, time travel, OPTIMIZE / Z-order) |
| Orchestration | Apache Airflow 2.10 |
| Serving | Streamlit + delta-rs, MongoDB, Spark Thrift Server (JDBC/ODBC for BI tools) |
| Quality | pytest, ruff, GitHub Actions |
| Packaging | Docker Compose |

## Getting started

### Docker

```bash
docker compose up --build                                  # load all months, dashboard on http://localhost:8501
docker compose --profile airflow up --build airflow mongo  # same load scheduled by Airflow, UI on http://localhost:8080
```

### Local

Requires Python 3.10 or 3.11 and Java 17+.

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
make install
make demo          # download Olist (~64 MB), cut it into monthly extracts, load them in order
make dashboard     # http://localhost:8501
make test
```

Useful commands:

| Command | Purpose |
|---|---|
| `python -m lakehouse run --batch DIR [DIR ...]` | Load extracts in order (`--full-refresh`, `--force`) |
| `python -m lakehouse history --table fact_orders` | Delta transaction log with `MERGE` metrics |
| `python -m lakehouse time-travel --table silver_orders --version 0` | Compare an old table version with the latest |
| `python -m lakehouse optimize [--vacuum]` | Compact and Z-order the facts |
| `python -m lakehouse export-mongo` | Publish marts to MongoDB |

Settings are in `config/local.yaml`; `gold.mode: full` switches to full rebuilds.

## Orchestration

![Airflow](docs/images/airflow.gif)

The DAG runs monthly from January 2018 with `catchup=True` and one active run, so the months are applied in order:
`wait_for_extract` → `is_first_run` → `load_initial_extract` (first month only) → `load_month` → `publish_to_mongodb` + `optimize_facts`.
Tasks retry twice; clearing and re-running any month is safe.

## Project structure

```
├── airflow/                 # DAG and Airflow image
├── config/                  # YAML settings (local, HDFS)
├── dashboard/               # Streamlit app + data snapshot for the online demo
├── docs/                    # Design decisions, images
├── scripts/                 # Olist download and replay, benchmark, Thrift Server
├── src/lakehouse/
│   ├── bronze.py            # Ingestion with batch metadata
│   ├── silver.py            # Typing, de-duplication, business keys
│   ├── quality.py           # Row rules, quarantine, integrity checks
│   ├── gold/                # Dimensions (SCD2), facts, marts, RFM and cohorts
│   ├── pipeline.py          # Run orchestration, idempotency, run log
│   └── cli.py
└── tests/
```

## Limitations

- Runs on a single machine (Spark local mode); `config/hdfs.yaml` points the same code at HDFS.
- All-time marts (RFM, cohorts, sellers) are still rebuilt on every load.
- Monthly extracts are replayed from a snapshot, so intermediate order statuses are not available.

## Data

Olist Brazilian E-commerce Public Dataset ([olist/work-at-olist-data](https://github.com/olist/work-at-olist-data)), published under [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). It is downloaded at run time; `dashboard/snapshot` keeps a 3 MB copy of the Gold marts and run logs for the online demo.

## License

Code: [MIT](LICENSE).
