"""Small helpers around Delta Lake reads, writes and MERGE."""

from __future__ import annotations

import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from lakehouse.config import Settings

log = logging.getLogger(__name__)


def exists(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def read(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def overwrite(df: DataFrame, path: str, files: int | None = None) -> None:
    """Replace the table. files=N coalesces small tables (marts, dims) into N files."""
    if files:
        df = df.coalesce(files)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)


def append(df: DataFrame, path: str, partition_by: str | None = None) -> None:
    writer = df.write.format("delta").mode("append")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.save(path)


def upsert(spark: SparkSession, df: DataFrame, path: str, keys: list[str]) -> None:
    """MERGE df into the Delta table at path on the given keys (creates the table if missing)."""
    if not exists(spark, path):
        overwrite(df, path)
        return

    condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def register(spark: SparkSession, settings: Settings, name: str, path: str) -> None:
    """Expose a Delta path as <database>.<name> in the metastore (for Thrift Server / BI)."""
    if not settings.register_tables:
        return
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {settings.database}")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {settings.database}.{name} USING DELTA LOCATION '{path}'"
    )
    log.info("Registered %s.%s", settings.database, name)
