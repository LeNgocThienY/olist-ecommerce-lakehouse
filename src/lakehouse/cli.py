"""Command line entry point: `python -m lakehouse <command>`."""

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
    for batch_dir in args.batch:
        result = run_batch(spark, settings, batch_dir, force=args.force)
        if result is None:
            print(f"skipped {batch_dir}: batch already processed")
            continue
        s = result.stage_seconds
        print(
            f"[{result.mode}] {result.batch_id}: {result.rows_landed} rows landed, "
            f"{result.rows_merged} merged, {result.rows_quarantined} quarantined | "
            f"{result.orders_affected} orders in {result.months_affected} months | "
            f"bronze {s['bronze']}s silver {s['silver']}s gold {s['gold']}s checks {s['checks']}s"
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
    print(f"{args.table}: version {args.version} has {old.count()} rows, latest {new.count()}")
    if "order_id" in new.columns and "order_status" in new.columns:
        changed = (
            new.alias("n")
            .join(old.alias("o"), "order_id")
            .where("n.order_status <> o.order_status")
            .groupBy("o.order_status", "n.order_status")
            .count()
            .orderBy("count", ascending=False)
        )
        print(f"Orders whose status changed since version {args.version}:")
        changed.show(truncate=False)
    spark.stop()


def cmd_optimize(args, settings) -> None:
    """Compact small files of the facts (and Z-order them) and clean up old files."""
    spark = build_spark(settings)
    for table, zorder in [("fact_orders", "customer_key"), ("fact_order_items", "product_key")]:
        path = settings.path(table)
        before = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["numFiles"]
        spark.sql(f"OPTIMIZE delta.`{path}` ZORDER BY ({zorder})")
        after = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["numFiles"]
        print(f"{table}: {before} files -> {after} files (Z-ordered by {zorder})")
        if args.vacuum:
            spark.sql(f"VACUUM delta.`{path}` RETAIN {args.retain_hours} HOURS")
    spark.stop()


def cmd_export_mongo(args, settings) -> None:
    from lakehouse.mongo_export import export

    spark = build_spark(settings)
    export(spark, settings)
    spark.stop()


def cmd_warmup(args, settings) -> None:
    """Start Spark once so the Delta jars are downloaded (used in Docker builds)."""
    spark = build_spark(settings)
    print("Spark", spark.version, "ready")
    spark.stop()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="lakehouse", description=__doc__)
    parser.add_argument("--config", help="YAML config (default: config/local.yaml)")
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="process one or more batch folders, in order")
    run.add_argument("--batch", nargs="+", required=True, help="e.g. data/batches/2018_01")
    run.add_argument("--full-refresh", action="store_true", help="delete local tables first")
    run.add_argument("--force", action="store_true", help="reprocess an already loaded batch")
    run.set_defaults(func=cmd_run)

    known = ", ".join(sorted(TABLES))
    history = sub.add_parser("history", help="show the Delta transaction log of a table")
    history.add_argument("--table", default="silver_orders", help=f"{known} or a Gold table")
    history.add_argument("--limit", type=int, default=20)
    history.set_defaults(func=cmd_history)

    travel = sub.add_parser("time-travel", help="compare a table version with the latest")
    travel.add_argument("--table", default="silver_orders")
    travel.add_argument("--version", type=int, default=0)
    travel.set_defaults(func=cmd_time_travel)

    optimize = sub.add_parser("optimize", help="OPTIMIZE / Z-ORDER the fact tables")
    optimize.add_argument("--vacuum", action="store_true")
    optimize.add_argument("--retain-hours", type=int, default=168)
    optimize.set_defaults(func=cmd_optimize)

    sub.add_parser("export-mongo", help="publish Gold marts to MongoDB").set_defaults(
        func=cmd_export_mongo
    )
    sub.add_parser("warmup", help="download Spark/Delta dependencies").set_defaults(func=cmd_warmup)

    args = parser.parse_args(argv)
    _setup_logging()
    settings = load_settings(args.config)
    if args.command == "run":
        missing = [b for b in args.batch if "://" not in b and not Path(b).is_dir()]
        if missing:
            sys.exit(f"Batch folder not found: {', '.join(missing)}")
    args.func(args, settings)


if __name__ == "__main__":
    main()
