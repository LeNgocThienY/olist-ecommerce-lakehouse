"""Copy the tables the dashboard reads into dashboard/snapshot (a few MB, committed).

The snapshot lets the dashboard run without Spark or a pipeline run, e.g. on
Streamlit Community Cloud. Each table is written as a fresh single-version Delta table.

    python scripts/export_dashboard_snapshot.py --source lakehouse
"""

from __future__ import annotations

import argparse
import shutil
from pathlib import Path

from deltalake import DeltaTable, write_deltalake

TABLES = {
    "gold/mart_overview": None,
    "gold/mart_monthly_sales": None,
    "gold/mart_state_monthly": None,
    "gold/mart_category_monthly": None,
    "gold/mart_delivery_vs_review": None,
    "gold/mart_rfm_segments": None,
    "gold/mart_cohort_retention": None,
    "gold/dim_customer": ["customer_unique_id"],  # only used to count address versions
    "ops/pipeline_runs": None,
    "ops/dq_results": None,
    "silver/_quarantine": None,
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source", default="lakehouse")
    parser.add_argument("--target", default="dashboard/snapshot")
    args = parser.parse_args()

    source, target = Path(args.source), Path(args.target)
    shutil.rmtree(target, ignore_errors=True)
    for name, columns in TABLES.items():
        if not (source / name / "_delta_log").exists():
            continue
        table = DeltaTable(str(source / name)).to_pyarrow_table(columns=columns)
        write_deltalake(str(target / name), table, mode="overwrite")
        print(f"{name}: {table.num_rows:,} rows")


if __name__ == "__main__":
    main()
