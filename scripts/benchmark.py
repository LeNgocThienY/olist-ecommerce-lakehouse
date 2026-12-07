"""Load every monthly extract twice, in incremental and in full Gold mode, and compare.

Both runs use the same code and the same data; only `gold.mode` differs. Results are
read back from each run's ops/pipeline_runs table and printed as a Markdown table.

    python scripts/benchmark.py                # run both modes (~30 min on a laptop)
    python scripts/benchmark.py --report-only  # print the table from a previous run
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pandas as pd
from deltalake import DeltaTable

MODES = ["incremental", "full"]


def run(mode: str, base: Path, batches: list[str]) -> None:
    shutil.rmtree(base, ignore_errors=True)
    env = {**os.environ, "GOLD_MODE": mode, "LAKEHOUSE_BASE_PATH": str(base)}
    subprocess.run([sys.executable, "-m", "lakehouse", "run", "--batch", *batches], env=env,
                   check=True)  # fmt: skip


def runs(base: Path) -> pd.DataFrame:
    df = DeltaTable(str(base / "ops" / "pipeline_runs")).to_pyarrow_table().to_pandas()
    return df[df.status == "SUCCESS"].sort_values("batch_id").set_index("batch_id")


def fact_rows_written(base: Path, runs_: pd.DataFrame) -> pd.Series:
    """Rows physically written to both fact tables by each batch, from the Delta log.

    A MERGE rewrites whole files, so this counts the untouched rows copied along with
    the changed ones; a full rebuild rewrites every row. Commits are matched to the run
    that started last before them (a batch with nothing to insert makes no commit).
    """
    starts = runs_["started_at"].sort_values()
    written = pd.Series(0, index=runs_.index)
    for table in ("fact_orders", "fact_order_items"):
        for commit in DeltaTable(str(base / "gold" / table)).history():
            if commit["operation"] not in ("WRITE", "MERGE"):
                continue
            ts = pd.Timestamp(commit["timestamp"], unit="ms", tz="UTC")
            batch = starts[starts <= ts].index[-1]
            written[batch] += int(commit.get("operationMetrics", {}).get("numOutputRows", 0))
    return written


def report(root: Path) -> str:
    inc, full = runs(root / "incremental"), runs(root / "full")
    w_inc = fact_rows_written(root / "incremental", inc)
    w_full = fact_rows_written(root / "full", full)
    rows = []
    for batch in inc.index:
        i, f = inc.loc[batch], full.loc[batch]
        rows.append(
            f"| {batch} | {int(i.orders_affected):,} | {int(i.months_affected)} | "
            f"{w_full[batch]:,} | {w_inc[batch]:,} | "
            f"{f.gold_seconds:.0f} s | {i.gold_seconds:.0f} s |"
        )
    later = inc.index[inc["mode"] == "incremental"]
    total_f, total_i = full.loc[later, "gold_seconds"].sum(), inc.loc[later, "gold_seconds"].sum()
    rows_f, rows_i = w_full[later].sum(), w_inc[later].sum()
    header = (
        "| Batch | Orders touched | Months touched | Fact rows written, full "
        "| Fact rows written, incremental | Gold time, full | Gold time, incremental |\n"
        "|---|---|---|---|---|---|---|"
    )
    summary = (
        f"\nOver the {len(later)} monthly batches: {rows_f:,} vs {rows_i:,} fact rows written "
        f"({(1 - rows_i / rows_f) * 100:.0f}% fewer), {total_f:.0f} s vs {total_i:.0f} s "
        f"of Gold time ({(total_i / total_f - 1) * 100:+.0f}% for incremental)."
    )
    return header + "\n" + "\n".join(rows) + "\n" + summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", default="benchmark")
    parser.add_argument("--batches", default="data/batches")
    parser.add_argument("--report-only", action="store_true")
    args = parser.parse_args()

    root = Path(args.root)
    if not args.report_only:
        batches = sorted(str(p) for p in Path(args.batches).iterdir() if p.is_dir())
        for mode in MODES:
            run(mode, root / mode, batches)
    print(report(root))


if __name__ == "__main__":
    main()
