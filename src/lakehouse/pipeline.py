"""One batch run: Bronze -> Silver (quality + MERGE) -> Gold (dims, facts, marts) -> checks."""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import reduce
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from lakehouse import bronze, delta_io, quality, silver
from lakehouse.config import Settings
from lakehouse.gold.dimensions import refresh_dimensions
from lakehouse.gold.facts import merge_facts
from lakehouse.gold.marts import refresh_marts

log = logging.getLogger(__name__)

# Reference data first, so the facts of the same batch can resolve their keys
SILVER_ORDER = [
    "category_translation", "products", "sellers", "customers", "orders", "order_items",
    "payments", "reviews",
]  # fmt: skip

RUNS_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType()),
        T.StructField("batch_id", T.StringType()),
        T.StructField("mode", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("rows_landed", T.LongType()),
        T.StructField("rows_merged", T.LongType()),
        T.StructField("rows_quarantined", T.LongType()),
        T.StructField("orders_affected", T.LongType()),
        T.StructField("months_affected", T.LongType()),
        T.StructField("bronze_seconds", T.DoubleType()),
        T.StructField("silver_seconds", T.DoubleType()),
        T.StructField("gold_seconds", T.DoubleType()),
        T.StructField("checks_seconds", T.DoubleType()),
        T.StructField("duration_seconds", T.DoubleType()),
        T.StructField("started_at", T.TimestampType()),
        T.StructField("error", T.StringType()),
    ]
)


@dataclass
class RunResult:
    run_id: str
    batch_id: str
    mode: str
    rows_landed: int = 0
    rows_merged: int = 0
    rows_quarantined: int = 0
    orders_affected: int = 0
    months_affected: int = 0
    stage_seconds: dict = field(default_factory=dict)


def already_processed(spark: SparkSession, settings: Settings, batch_id: str) -> bool:
    path = settings.path("pipeline_runs")
    if not delta_io.exists(spark, path):
        return False
    runs = delta_io.read(spark, path)
    done = runs.where((runs.batch_id == batch_id) & (runs.status == "SUCCESS"))
    return done.limit(1).count() > 0


def run_batch(
    spark: SparkSession,
    settings: Settings,
    batch_dir: str,
    batch_id: str | None = None,
    force: bool = False,
) -> RunResult | None:
    """Process one batch folder. A batch that already succeeded is skipped unless force=True."""
    batch_id = batch_id or Path(batch_dir).name
    if not force and already_processed(spark, settings, batch_id):
        log.info("Batch %s already processed, skipping (use --force to reprocess)", batch_id)
        return None

    initial = not delta_io.exists(spark, settings.path("silver_orders"))
    full = initial or settings.gold_mode == "full"
    result = RunResult(
        run_id=uuid.uuid4().hex[:12],
        batch_id=batch_id,
        mode="initial" if initial else ("full" if full else "incremental"),
    )
    started, clock = datetime.now(timezone.utc).replace(tzinfo=None), time.perf_counter()
    log.info("Run %s | batch=%s | mode=%s", result.run_id, batch_id, result.mode)

    def stage(name, t0):
        result.stage_seconds[name] = round(time.perf_counter() - t0, 2)
        log.info("%s done in %.1fs", name.capitalize(), result.stage_seconds[name])

    try:
        t0 = time.perf_counter()
        # A forced re-run, or a re-run after a failed attempt, must not repeat quarantined rows
        _drop_quarantine(spark, settings, batch_id)
        landed = bronze.ingest(spark, settings, batch_dir, batch_id)
        result.rows_landed = sum(df.count() for df in landed.values())
        stage("bronze", t0)

        t0 = time.perf_counter()
        valid_batch, checks = {}, []
        for entity in [e for e in SILVER_ORDER if e in landed]:
            typed = silver.transform(entity, landed[entity])
            valid, invalid, results = quality.split_valid_invalid(entity, typed)
            valid = valid.cache()
            merged = valid.count()
            quarantined = results[0].total - merged
            result.rows_merged += merged
            result.rows_quarantined += quarantined
            if quarantined:
                delta_io.append(invalid, settings.path("quarantine"))
            delta_io.upsert(spark, valid, settings.path(f"silver_{entity}"), silver.KEYS[entity])
            valid_batch[entity] = valid
            checks += results
        _ensure_silver_tables(spark, settings)
        quality.record_results(spark, settings, result.run_id, batch_id, "silver", checks)
        stage("silver", t0)

        t0 = time.perf_counter()
        touched = [
            valid_batch[e].select("order_id")
            for e in ("orders", "order_items", "payments", "reviews")
            if e in valid_batch
        ]
        affected = reduce(lambda a, b: a.union(b), touched).distinct().cache()
        result.orders_affected = affected.count()

        refresh_dimensions(spark, settings, valid_batch, full=full)
        months = merge_facts(spark, settings, None if full else affected)
        result.months_affected = len(months)
        refresh_marts(spark, settings, None if full else months)
        stage("gold", t0)

        t0 = time.perf_counter()
        gold = quality.gold_checks(spark, settings)
        quality.record_results(spark, settings, result.run_id, batch_id, "gold", gold)
        stage("checks", t0)
        quality.raise_on_failures(gold, settings)

        _log_run(spark, settings, result, "SUCCESS", started, clock)
        for df in [*valid_batch.values(), affected]:
            df.unpersist()
        return result
    except Exception as exc:
        _log_run(spark, settings, result, "FAILED", started, clock, str(exc)[:1000])
        raise


def _drop_quarantine(spark: SparkSession, settings: Settings, batch_id: str) -> None:
    """Remove rows that an earlier attempt of this batch quarantined."""
    path = settings.path("quarantine")
    if delta_io.exists(spark, path):
        DeltaTable.forPath(spark, path).delete(F.col("_batch_id") == batch_id)


def _ensure_silver_tables(spark: SparkSession, settings: Settings) -> None:
    """Create empty Silver tables for entities no batch has delivered yet (e.g. no reviews)."""
    for entity in SILVER_ORDER:
        path = settings.path(f"silver_{entity}")
        if not delta_io.exists(spark, path):
            empty = spark.createDataFrame([], bronze.schema(entity))
            empty = empty.withColumn("_batch_id", F.lit(None).cast("string")).withColumn(
                "_ingested_at", F.lit(None).cast("timestamp")
            )
            delta_io.overwrite(silver.transform(entity, empty), path)


def _log_run(spark, settings, result, status, started, clock, error=None) -> None:
    s = result.stage_seconds
    duration = round(time.perf_counter() - clock, 2)
    row = (
        result.run_id, result.batch_id, result.mode, status, result.rows_landed,
        result.rows_merged, result.rows_quarantined, result.orders_affected,
        result.months_affected, s.get("bronze"), s.get("silver"), s.get("gold"),
        s.get("checks"), duration, started, error,
    )  # fmt: skip
    delta_io.append(spark.createDataFrame([row], RUNS_SCHEMA), settings.path("pipeline_runs"))
    log.info("Run %s finished: %s in %.1fs", result.run_id, status, duration)
