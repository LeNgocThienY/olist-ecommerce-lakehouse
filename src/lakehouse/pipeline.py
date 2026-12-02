"""End-to-end batch run: Bronze -> Silver (MERGE) -> Gold (dims, fact, marts) -> checks."""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from lakehouse import bronze, delta_io, quality, silver
from lakehouse.config import Settings
from lakehouse.gold.dimensions import refresh_dimensions
from lakehouse.gold.facts import merge_fact_sales
from lakehouse.gold.marts import refresh_marts

log = logging.getLogger(__name__)

RUNS_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType()),
        T.StructField("batch_id", T.StringType()),
        T.StructField("mode", T.StringType()),
        T.StructField("input_path", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("bronze_rows", T.LongType()),
        T.StructField("valid_rows", T.LongType()),
        T.StructField("quarantined_rows", T.LongType()),
        T.StructField("silver_rows_after", T.LongType()),
        T.StructField("started_at", T.TimestampType()),
        T.StructField("duration_seconds", T.DoubleType()),
        T.StructField("error", T.StringType()),
    ]
)


@dataclass
class RunResult:
    run_id: str
    batch_id: str
    mode: str
    bronze_rows: int = 0
    valid_rows: int = 0
    quarantined_rows: int = 0
    silver_rows_after: int = 0


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def already_processed(spark: SparkSession, settings: Settings, batch_id: str) -> bool:
    path = settings.path("pipeline_runs")
    if not delta_io.exists(spark, path):
        return False
    runs = delta_io.read(spark, path)
    return runs.where((runs.batch_id == batch_id) & (runs.status == "SUCCESS")).limit(1).count() > 0


def run_batch(
    spark: SparkSession,
    settings: Settings,
    input_path: str,
    batch_id: str | None = None,
    force: bool = False,
) -> RunResult | None:
    """Process one source file. Batches are idempotent: a batch that already
    succeeded is skipped unless force=True."""
    batch_id = batch_id or Path(input_path).stem
    if not force and already_processed(spark, settings, batch_id):
        log.info("Batch %s was already processed, skipping (use --force to reprocess)", batch_id)
        return None
    initial = not delta_io.exists(spark, settings.path("silver_orders"))
    result = RunResult(run_id=uuid.uuid4().hex[:12], batch_id=batch_id,
                       mode="initial" if initial else "incremental")  # fmt: skip
    started, clock = _utcnow(), time.perf_counter()
    log.info("Run %s | batch=%s | mode=%s", result.run_id, batch_id, result.mode)

    try:
        # Bronze: append the raw file
        landed = bronze.ingest(spark, settings, input_path, batch_id)
        result.bronze_rows = landed.count()
        log.info("Bronze: %d rows landed", result.bronze_rows)

        # Silver: type, validate, quarantine bad rows, MERGE good rows on Order_ID
        typed = silver.transform(landed)
        valid, invalid, counts = quality.split_valid_invalid(typed, quality.silver_rules(settings))
        result.valid_rows = valid.count()
        result.quarantined_rows = counts["_total"] - result.valid_rows
        if result.quarantined_rows:
            delta_io.append(invalid, settings.path("silver_quarantine"))
        quality.record_results(
            spark, settings, result.run_id, batch_id, "silver",
            [(name, n, counts["_total"]) for name, n in counts.items() if name != "_total"],
        )  # fmt: skip
        log.info("Silver: %d valid, %d quarantined", result.valid_rows, result.quarantined_rows)

        delta_io.upsert(spark, valid, settings.path("silver_orders"), keys=["Order_ID"])
        silver_all = delta_io.read(spark, settings.path("silver_orders")).cache()
        result.silver_rows_after = silver_all.count()

        # Gold: dimensions (SCD2 customer), fact MERGE, marts
        refresh_dimensions(spark, settings, silver_all, valid, initial=initial)
        merge_fact_sales(spark, settings, valid)
        marts = refresh_marts(spark, settings, silver_all)
        log.info("Gold: star schema + %d marts refreshed", len(marts))

        checks = quality.gold_checks(spark, settings)
        quality.record_results(spark, settings, result.run_id, batch_id, "gold", checks)
        quality.raise_on_failures(checks, settings)

        _log_run(spark, settings, result, input_path, "SUCCESS", started, clock)
        silver_all.unpersist()
        return result
    except Exception as exc:
        _log_run(spark, settings, result, input_path, "FAILED", started, clock, str(exc)[:1000])
        raise


def _log_run(spark, settings, result, input_path, status, started, clock, error=None) -> None:
    row = (
        result.run_id, result.batch_id, result.mode, str(input_path), status,
        result.bronze_rows, result.valid_rows, result.quarantined_rows,
        result.silver_rows_after, started, round(time.perf_counter() - clock, 2), error,
    )  # fmt: skip
    delta_io.append(spark.createDataFrame([row], RUNS_SCHEMA), settings.path("pipeline_runs"))
    log.info("Run %s finished: %s in %.1fs", result.run_id, status, row[10])
