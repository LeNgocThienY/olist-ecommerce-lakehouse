# Design decisions

Why the pipeline is built the way it is, and what was traded off.

## Replaying a snapshot as monthly extracts

Olist publishes one snapshot. A pipeline that only ever loads one file never has to deal with updates, late data or re-runs, which is most of the real work. `scripts/prepare_olist.py` therefore cuts the snapshot into the extracts a source system would have sent at the end of each month:

- an order is exported in the month it was placed, with the status it had at month end (timestamps after the cutoff are cleared and the status is rebuilt from the last milestone reached);
- it is exported again in each later month in which it reached a new milestone (approved, shipped, delivered), which produces genuine updates for the Silver `MERGE`;
- reviews arrive in the month they were written, often after the order's month, which produces late-arriving data for `fact_orders`.

Nothing is invented: every value comes from the original files.

## Bronze keeps strings

Bronze reads every column as a string and adds `_batch_id`, `_source_file` and `_ingested_at`. A malformed value can then never fail ingestion, and the raw value stays available for audit and replays. Typing happens in Silver, where a failure becomes a quarantined row with a reason instead of a crashed job.

## Errors are quarantined, warnings are counted

Every rule has a severity. `error` rules (missing keys, unknown status, non-positive price) send the row to `silver/_quarantine` with the list of failed rules. `warn` rules (a delivered order without a delivery date, a product without a category, payments that do not add up to items + freight) keep the row and record the count in `ops/dq_results`.

The split matters on real data: Olist has a few hundred rows with known oddities. Dropping them would bias revenue; failing the run would block the pipeline for an issue the business already accepts.

## Two facts with different grains

| Fact | Grain | Changes after load? | Write pattern |
|---|---|---|---|
| `fact_order_items` | one order line | No: price, product and seller are fixed at sale | Insert-only `MERGE` |
| `fact_orders` | one order | Yes: status, delivery date, review | Upsert `MERGE` on the orders a batch touched |

Putting status or review on the order-line fact would force rewriting every line of an order each time it changes, and the review score would be repeated per line (an order with 3 items would count its review 3 times in an average).

## SCD Type 2 on the customer address

Olist gives every order a new `customer_id`. The real customer is `customer_unique_id`, and some customers order from different addresses over time. `dim_customer` keeps one version per address with `valid_from`, `valid_to` and `is_current`. Facts are linked with a point-in-time join (order date between `valid_from` and `valid_to`), so revenue by state is reported where the customer lived at the time of each order.

Using `customer_id` as the customer would have counted 99,441 customers instead of 96,096, and every repeat-purchase metric would have been close to zero.

The SCD2 update is a single `MERGE`: changed customers are staged twice, once with a key that matches (to close the old version) and once with a NULL key that never matches (to insert the new one). Orders older than the current version (late data) do not rewrite history.

## Hash surrogate keys

Dimension keys are `xxhash64` of the natural key instead of `row_number()`. A sequence depends on the order rows are processed in, so re-running or loading in a different order would change keys and break facts. A hash is stable, needs no lookup to assign, and lets a fact be built without joining the dimension first. The trade-off is a tiny collision risk on 64 bits, irrelevant at this scale.

## Incremental Gold

A batch records which orders it touched (new orders, status updates, new items, payments or reviews). Only those orders are rebuilt in `fact_orders`, and only their months are recomputed in the monthly marts (`replaceWhere` on `order_month`). Facts are partitioned by `order_month` and the `MERGE` condition names the touched months, so Delta skips the other partitions.

Without more, a `MERGE` still rewrites every file that holds a changed row: updating 3 orders in a month rewrites the whole month. The fact tables therefore enable Delta **deletion vectors**: the old version of a row is marked as deleted in a small side file and only the new rows are written. `python -m lakehouse optimize` later compacts the files and drops the deleted rows.

`gold.mode: full` rebuilds everything from Silver on each run. It exists as a baseline for the benchmark, and a test checks that both modes produce identical tables.

All-time marts (RFM, cohorts, seller performance) are still rebuilt on every run. They are small aggregates over the facts, and making them incremental would add complexity for little gain at this size.

## Idempotent batches

Each run is logged in `ops/pipeline_runs`. A batch that already succeeded is skipped, so a scheduler can retry or backfill without double-loading. Every write is either a `MERGE` on a business key or a `replaceWhere` on the months being recomputed, so even a forced re-run (`--force`) converges to the same state.
