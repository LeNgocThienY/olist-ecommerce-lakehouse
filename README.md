# Olist E-commerce Lakehouse

[![CI](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11-blue)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4)
![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE)

**English** | [Tiếng Việt](README.vi.md)

An incremental lakehouse for the [Olist Brazilian e-commerce dataset](https://github.com/olist/work-at-olist-data) (≈100k real orders, 8 source tables, 2016–2018), built with PySpark and Delta Lake and scheduled with Airflow.

## The problem

Olist's data is spread over 8 tables with the issues real sources have: every order gets a new customer id, orders change status for weeks after they are placed, reviews arrive after delivery, a few hundred rows break business rules, and some categories have no English name. Loading it once is easy. Keeping an analytics model correct as monthly extracts keep arriving is the actual job.

## What the pipeline does

- Replays the snapshot as **11 monthly extracts** (one history load + 10 months), including status updates of older orders and late reviews ([why and how](docs/design-decisions.md#replaying-a-snapshot-as-monthly-extracts)).
- Loads each extract through **Bronze → Silver → Gold** Delta tables with `MERGE`, so updates replace rows instead of duplicating them.
- Validates every row against **20 rules** with two severities: errors go to a quarantine table with the reasons, warnings are counted.
- Models a **star schema** with two facts at different grains and a **SCD Type 2** customer dimension that follows customers across addresses.
- Recomputes Gold **incrementally**: only the orders and months a batch touched, with deletion vectors so a `MERGE` writes only the changed rows.
- Runs **14 integrity checks** after each load (row parity with Silver, unique keys, orphan foreign keys, SCD2 validity, payment reconciliation). An error fails the run.
- Is **idempotent**: a loaded batch is skipped, so Airflow can retry and backfill safely.

## Results

**Incremental vs full rebuild.** `scripts/benchmark.py` loads all 11 extracts twice with the same code and data; only `gold.mode` differs. Spark local mode on 4 vCPUs.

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

- Over the 10 monthly loads, incremental Gold writes **92% fewer fact rows** (139,794 vs 1,728,699). The last extract updates 7 orders and writes 7 rows instead of 212,091.
- It is **not faster at this size**: about 40 s of Gold time per batch against 35 s for a full rebuild. Gold takes the same time for 7 orders as for 10,000, so the time is Spark's fixed cost per query, not data; `MERGE` with deletion vectors adds work that a plain overwrite skips.
- The cost of a full rebuild grows with the table (rows written rise every month above), while the incremental cost follows the size of the batch.

**Findings in the data** (from the Gold marts):

- **Late delivery is what drives bad reviews.** Orders delivered 7+ days before the estimate average 4.31 stars with 9% of reviews at 1–2 stars; orders 8+ days late average 1.70 with 79% at 1–2 stars.
- **Delivery is a regional problem.** 6.8% of delivered orders arrive late overall, 4.5% in São Paulo but 12.1% in Rio de Janeiro and 21.4% in Alagoas, where the median delivery takes 22 days against 7 in São Paulo.
- **Almost nobody comes back.** 99,441 orders come from 96,096 customers; only 0.45% of a monthly cohort orders again the next month. Repeat customers are 3% of the base and 6% of revenue, so the RFM mart scores frequency on actual repeat orders and splits one-time buyers by basket size and recency instead.
- **The source is mostly clean, not entirely.** No row breaks an error rule, but 610 products have no category, 312 orders have payments that differ from items + freight by more than 1 BRL, and 8 orders are `delivered` without a delivery date. These are kept and counted in `ops/dq_results`.
- **Customers do move.** 223 customers ordered from more than one address, so `dim_customer` holds 96,326 versions for 96,096 customers.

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

### Star schema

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

Design choices (two fact grains, SCD2 on address, hash keys, incremental Gold, severities) are explained in [docs/design-decisions.md](docs/design-decisions.md).

## Dashboard

| Sales | Delivery & reviews | Customers | Pipeline & data quality |
|---|---|---|---|
| ![Sales](docs/images/dashboard_1.png) | ![Delivery](docs/images/dashboard_2.png) | ![Customers](docs/images/dashboard_3.png) | ![Ops](docs/images/dashboard_4.png) |

## Quick start

### Docker

```bash
docker compose up --build                                  # load all months, dashboard on :8501
docker compose --profile airflow up --build airflow mongo  # same load, scheduled by Airflow on :8080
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

One month at a time:

```bash
python scripts/prepare_olist.py
python -m lakehouse run --batch data/batches/2017_12        # history load
python -m lakehouse run --batch data/batches/2018_01        # incremental
python -m lakehouse time-travel --table silver_orders --version 0
```

## Orchestration

`airflow/dags/olist_lakehouse.py` runs monthly from January 2018 with `catchup=True` and `max_active_runs=1`, so Airflow backfills the months in order, as the schedule would have run them:

`wait_for_extract` (file sensor) → `is_first_run` → `load_initial_extract` → `load_month` → `publish_to_mongodb` + `optimize_facts`

Tasks retry twice. Because batches are idempotent, clearing and re-running any month is safe.

## CLI

| Command | Purpose |
|---|---|
| `python -m lakehouse run --batch DIR [DIR ...]` | Load extracts in order. `--full-refresh`, `--force` |
| `python -m lakehouse history --table fact_orders` | Delta transaction log with `MERGE` metrics |
| `python -m lakehouse time-travel --table silver_orders --version 0` | Compare an old version with the latest |
| `python -m lakehouse optimize [--vacuum]` | Compact and Z-order the facts |
| `python -m lakehouse export-mongo` | Publish marts to MongoDB |
| `python scripts/start_thrift_server.py` | Serve Gold tables over JDBC/ODBC (Power BI) |

Settings are in `config/local.yaml`; `gold.mode: full` switches to full rebuilds. `LAKEHOUSE_BASE_PATH`, `GOLD_MODE`, `MONGO_URI` and `MONGO_ENABLED` override the file.

## Tests

16 tests cover typing, quarantine and severities, SCD2 (bootstrap, merge, re-run), fact metrics and point-in-time joins, RFM and cohorts, the snapshot replay, and end-to-end runs. One of them loads the same batches in incremental and in full mode and asserts that every Gold table is identical. CI runs lint, the tests and the full demo on every push.

## Limitations and next steps

- **Scale.** 100k orders fit on a laptop, and at this size Spark's fixed cost per query dominates the run time. The incremental design pays off in data rewritten (see the benchmark) more than in seconds; the time gap would grow with the data.
- **Not everything is incremental.** All-time marts (overview, sellers, RFM, cohorts) and the integrity checks still read the full facts on each run. Next step: maintain them from the affected customers and months only.
- **Replay, not a live source.** The monthly extracts are rebuilt from a snapshot, so an order's history only shows the states the snapshot kept (no intermediate statuses, no deleted rows).
- **Single node.** Runs on Spark local mode. `config/hdfs.yaml` points the same code at HDFS; the cluster setup is not part of this repository.

## Project structure

```
├── airflow/                 # DAG + Airflow image
├── config/                  # YAML settings (local, HDFS)
├── dashboard/app.py         # Streamlit, reads Delta with delta-rs (no Spark)
├── docs/                    # Design decisions, screenshots
├── scripts/
│   ├── benchmark.py         # Incremental vs full Gold comparison
│   ├── prepare_olist.py     # Download + replay as monthly extracts
│   └── start_thrift_server.py
├── src/lakehouse/
│   ├── bronze.py            # Ingestion with batch metadata
│   ├── silver.py            # Typing, de-duplication, business keys
│   ├── quality.py           # Row rules, quarantine, Gold integrity checks
│   ├── gold/
│   │   ├── dimensions.py    # Product, seller, date, SCD2 customer
│   │   ├── facts.py         # fact_orders, fact_order_items
│   │   ├── marts.py         # Monthly (incremental) and all-time marts
│   │   └── customer_analytics.py
│   ├── pipeline.py          # Run orchestration, idempotency, run log
│   └── cli.py
└── tests/
```

## Data

Olist Brazilian E-commerce Public Dataset, downloaded from [olist/work-at-olist-data](https://github.com/olist/work-at-olist-data). Olist publishes it under [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/); it is downloaded at run time and not stored in this repository.

## License

Code: [MIT](LICENSE).
