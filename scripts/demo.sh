#!/usr/bin/env sh
# Full demo: download Olist, cut it into monthly extracts, load them in order.
set -e
PYTHON="${PYTHON:-python}"

[ -d data/batches/2017_12 ] || $PYTHON scripts/prepare_olist.py
$PYTHON -m lakehouse run --full-refresh --batch $(ls -d data/batches/*/ | sort)
$PYTHON -m lakehouse optimize
$PYTHON -m lakehouse history --table fact_orders --limit 5
$PYTHON -m lakehouse time-travel --table silver_orders --version 0
