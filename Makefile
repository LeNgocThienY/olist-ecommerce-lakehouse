PYTHON ?= python
CONFIG ?= config/local.yaml
LAKEHOUSE = $(PYTHON) -m lakehouse --config $(CONFIG)

.PHONY: help install data demo dashboard optimize test lint benchmark clean

help:               ## list the available commands
	@grep -E '^[a-z]+:.*## ' Makefile | sed 's/:.*## /\t/'

install:            ## install the pipeline, dashboard and dev tools
	$(PYTHON) -m pip install -r requirements.txt -e ".[dev]"

data:               ## download Olist and cut it into monthly extracts
	$(PYTHON) scripts/prepare_olist.py

demo:               ## load every monthly extract in order
	PYTHON=$(PYTHON) sh scripts/demo.sh

dashboard:          ## start the Streamlit dashboard on http://localhost:8501
	streamlit run dashboard/app.py

optimize:           ## compact and Z-order the fact tables
	$(LAKEHOUSE) optimize

test:               ## run the pytest suite
	$(PYTHON) -m pytest

lint:               ## ruff lint and format check
	ruff check src tests scripts dashboard airflow
	ruff format --check src tests scripts dashboard airflow

benchmark:          ## rows written and time per load
	$(PYTHON) scripts/benchmark.py

clean:              ## delete generated tables and Spark files
	rm -rf lakehouse benchmark spark-warehouse metastore_db derby.log
