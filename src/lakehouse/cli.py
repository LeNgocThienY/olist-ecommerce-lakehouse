"""Command line entry point: `python -m lakehouse.cli <command>`."""

from __future__ import annotations

import argparse
import logging
import shutil
import sys
from pathlib import Path

from lakehouse import delta_io
from lakehouse.config import TABLES, load_settings
from lakehouse.spark import build_spark


def _setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)


def cmd_run(args, settings) -> None:
    from lakehouse.pipeline import run_batch

    if args.full_refresh and "://" not in settings.base_path:
        shutil.rmtree(settings.base_path, ignore_errors=True)
    spark = build_spark(settings)
    for path in args.input:
        batch_id = args.batch_id if len(args.input) == 1 else None
        result = run_batch(spark, settings, path, batch_id, force=args.force)
        if result is None:
            print(f"skipped {path}: batch already processed")
            continue
        print(
            f"[{result.mode}] {result.batch_id}: {result.bronze_rows} landed, "
            f"{result.valid_rows} merged, {result.quarantined_rows} quarantined, "
            f"silver now {result.silver_rows_after} orders"
        )
    if settings.mongo_enabled:
        from lakehouse.mongo_export import export

        export(spark, settings)
    spark.stop()


def cmd_history(args, settings) -> None:
    from delta.tables import DeltaTable

    spark = build_spark(settings)
    history = DeltaTable.forPath(spark, settings.path(args.table)).history()
    history.select("version", "timestamp", "operation", "operationMetrics").show(
        args.limit, truncate=90
    )
    spark.stop()


def cmd_time_travel(args, settings) -> None:
    spark = build_spark(settings)
    path = settings.path(args.table)
    old = spark.read.format("delta").option("versionAsOf", args.version).load(path)
    new = delta_io.read(spark, path)
    print(f"{args.table}: version {args.version} has {old.count()} rows, latest has {new.count()}")
    if "Order_ID" in new.columns:
        added = new.join(old, "Order_ID", "left_anti").count()
        print(f"Rows added since version {args.version}: {added}")
    if "Order_Status" in new.columns:
        updated = (
            new.alias("n")
            .join(old.alias("o"), "Order_ID")
            .where("n.Order_Status <> o.Order_Status")
            .count()
        )
        print(f"Orders whose status changed since version {args.version}: {updated}")
    spark.stop()


def cmd_export_mongo(args, settings) -> None:
    from lakehouse.mongo_export import export

    spark = build_spark(settings)
    export(spark, settings)
    spark.stop()


def cmd_warmup(args, settings) -> None:
    """Start Spark once so the Delta jars are downloaded (used in the Docker build)."""
    spark = build_spark(settings)
    print("Spark", spark.version, "ready")
    spark.stop()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="lakehouse", description=__doc__)
    parser.add_argument("--config", help="YAML config (default: config/local.yaml)")
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="process one or more source CSV files, in order")
    run.add_argument("--input", nargs="+", required=True)
    run.add_argument("--batch-id")
    run.add_argument("--full-refresh", action="store_true", help="delete local tables first")
    run.add_argument("--force", action="store_true", help="reprocess an already loaded batch")
    run.set_defaults(func=cmd_run)

    tables = sorted(TABLES)
    history = sub.add_parser("history", help="show the Delta transaction log of a table")
    history.add_argument("--table", default="silver_orders", help=f"one of {tables} or a mart")
    history.add_argument("--limit", type=int, default=20)
    history.set_defaults(func=cmd_history)

    travel = sub.add_parser("time-travel", help="compare a table version with the latest")
    travel.add_argument("--table", default="silver_orders")
    travel.add_argument("--version", type=int, default=0)
    travel.set_defaults(func=cmd_time_travel)

    sub.add_parser("export-mongo", help="publish Gold marts to MongoDB").set_defaults(
        func=cmd_export_mongo
    )
    sub.add_parser("warmup", help="download Spark/Delta dependencies").set_defaults(func=cmd_warmup)

    args = parser.parse_args(argv)
    _setup_logging()
    settings = load_settings(args.config)
    if args.command == "run":
        missing = [p for p in args.input if "://" not in p and not Path(p).exists()]
        if missing:
            sys.exit(f"Input not found: {', '.join(missing)}")
    args.func(args, settings)


if __name__ == "__main__":
    main()
