PYTHON ?= python
CONFIG ?= config/local.yaml
LAKEHOUSE = $(PYTHON) -m lakehouse --config $(CONFIG)

.PHONY: install data test lint demo dashboard optimize benchmark clean

install:
	$(PYTHON) -m pip install -r requirements-dev.txt
	$(PYTHON) -m pip install --no-deps -e .

data:               ## download Olist and cut it into monthly extracts
	$(PYTHON) scripts/prepare_olist.py

test:
	$(PYTHON) -m pytest

lint:
	ruff check src tests scripts dashboard airflow
	ruff format --check src tests scripts dashboard airflow

demo:               ## load every monthly extract in order
	PYTHON=$(PYTHON) sh scripts/demo.sh

dashboard:
	streamlit run dashboard/app.py

optimize:
	$(LAKEHOUSE) optimize

benchmark:          ## load all extracts in incremental and in full mode, compare rows written and time
	$(PYTHON) scripts/benchmark.py

clean:
	rm -rf lakehouse benchmark spark-warehouse metastore_db derby.log
