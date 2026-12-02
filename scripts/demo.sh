#!/usr/bin/env sh
# Full demo: initial load -> two generated monthly batches -> incremental load.
set -e
PYTHON="${PYTHON:-python}"

$PYTHON -m lakehouse run --full-refresh --input data/raw/EcommerceSalesDataset.csv
$PYTHON scripts/generate_batch.py --month 2025-01
$PYTHON scripts/generate_batch.py --month 2025-02
$PYTHON -m lakehouse run --input data/incoming/orders_2025_01.csv data/incoming/orders_2025_02.csv
$PYTHON -m lakehouse history --table silver_orders
$PYTHON -m lakehouse time-travel --table silver_orders --version 0
