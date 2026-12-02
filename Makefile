PYTHON ?= python
CONFIG ?= config/local.yaml
LAKEHOUSE = $(PYTHON) -m lakehouse --config $(CONFIG)

.PHONY: install test lint initial batches incremental demo dashboard history clean

install:
	$(PYTHON) -m pip install -r requirements-dev.txt
	$(PYTHON) -m pip install --no-deps -e .

test:
	$(PYTHON) -m pytest

lint:
	ruff check src tests scripts dashboard
	ruff format --check src tests scripts dashboard

initial:            ## full rebuild from the raw dataset
	$(LAKEHOUSE) run --full-refresh --input data/raw/EcommerceSalesDataset.csv

batches:            ## simulate two new monthly source files
	$(PYTHON) scripts/generate_batch.py --month 2025-01
	$(PYTHON) scripts/generate_batch.py --month 2025-02

incremental:        ## load the new files (already loaded batches are skipped)
	$(LAKEHOUSE) run --input data/incoming/orders_2025_01.csv data/incoming/orders_2025_02.csv

demo:               ## initial load -> 2 generated batches -> incremental load
	PYTHON=$(PYTHON) sh scripts/demo.sh

dashboard:
	streamlit run dashboard/app.py

history:
	$(LAKEHOUSE) history --table dim_customer

clean:
	rm -rf lakehouse spark-warehouse metastore_db derby.log
