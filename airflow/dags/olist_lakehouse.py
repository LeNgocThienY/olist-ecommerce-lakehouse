"""Monthly lakehouse load, orchestrated by Airflow.

Each DAG run processes the extract of one month (data/batches/YYYY_MM). With catchup on,
Airflow backfills every month since start_date in order, one run at a time, exactly as a
real monthly schedule would have done. Re-running a month is safe: the pipeline skips a
batch that already succeeded, and `lakehouse run --force` reprocesses it on purpose.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator
from airflow.sensors.python import PythonSensor

PROJECT = os.getenv("LAKEHOUSE_HOME", "/opt/lakehouse")
LAKEHOUSE = f"cd {PROJECT} && python -m lakehouse"
INITIAL_BATCH = "2017_12"
# The extract for month M is available once M is over: data_interval_start is M
MONTH = "{{ data_interval_start.strftime('%Y_%m') }}"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=1),
}


def _extract_ready(month: str) -> bool:
    return os.path.exists(f"{PROJECT}/data/batches/{month}/orders.csv")


def _is_first_run(**context) -> bool:
    """Only the first scheduled month needs the initial (history) extract."""
    return context["data_interval_start"].strftime("%Y_%m") == "2018_01"


with DAG(
    dag_id="olist_lakehouse_monthly",
    description="Bronze -> Silver -> Gold load of the monthly Olist extract",
    start_date=datetime(2018, 1, 1),
    end_date=datetime(2018, 10, 31),
    schedule="@monthly",
    catchup=True,
    max_active_runs=1,  # months must be applied in order (SCD2, MERGE)
    default_args=default_args,
    tags=["lakehouse", "olist"],
) as dag:
    # A plain path check: FileSensor would also need an fs_default connection
    wait_for_extract = PythonSensor(
        task_id="wait_for_extract",
        python_callable=_extract_ready,
        op_kwargs={"month": MONTH},
        poke_interval=60,
        timeout=60 * 60 * 6,
        mode="reschedule",
    )

    first_run = ShortCircuitOperator(
        task_id="is_first_run",
        python_callable=_is_first_run,
        ignore_downstream_trigger_rules=False,
    )

    load_history = BashOperator(
        task_id="load_initial_extract",
        bash_command=f"{LAKEHOUSE} run --batch data/batches/{INITIAL_BATCH}",
    )

    load_month = BashOperator(
        task_id="load_month",
        bash_command=f"{LAKEHOUSE} run --batch data/batches/{MONTH}",
        # Runs after the history load in the first month, on its own afterwards
        trigger_rule="none_failed",
    )

    publish = BashOperator(
        task_id="publish_to_mongodb",
        bash_command=f"{LAKEHOUSE} export-mongo",
    )

    optimize = BashOperator(
        task_id="optimize_facts",
        bash_command=f"{LAKEHOUSE} optimize",
    )

    wait_for_extract >> first_run >> load_history >> load_month
    wait_for_extract >> load_month
    load_month >> [publish, optimize]
