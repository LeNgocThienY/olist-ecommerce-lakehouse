"""Bronze layer: land each source file as-is, with ingestion metadata."""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from lakehouse import delta_io
from lakehouse.config import Settings

log = logging.getLogger(__name__)

# Source columns per entity, as exported by the Olist source system
SOURCE_COLUMNS = {
    "orders": [
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ],
    "order_items": [
        "order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date",
        "price", "freight_value",
    ],
    "customers": [
        "customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city",
        "customer_state",
    ],
    "payments": [
        "order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value",
    ],
    "reviews": [
        "review_id", "order_id", "review_score", "review_comment_title",
        "review_comment_message", "review_creation_date", "review_answer_timestamp",
    ],
    "products": [
        "product_id", "product_category_name", "product_name_lenght",
        "product_description_lenght", "product_photos_qty", "product_weight_g",
        "product_length_cm", "product_height_cm", "product_width_cm",
    ],
    "sellers": ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    "category_translation": ["product_category_name", "product_category_name_english"],
}  # fmt: skip


def schema(entity: str) -> StructType:
    # Everything is read as string: typing and validation happen in Silver, so a
    # malformed value never breaks ingestion and the raw value is kept for audit.
    return StructType([StructField(c, StringType(), True) for c in SOURCE_COLUMNS[entity]])


def read_source(spark: SparkSession, entity: str, path: str) -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("multiLine", True)  # review comments contain line breaks
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .schema(schema(entity))
        .csv(path)
    )


def batch_files(batch_dir: str) -> dict[str, str]:
    """Entity -> CSV path for the files present in a batch folder."""
    folder = Path(batch_dir)
    return {e: str(folder / f"{e}.csv") for e in SOURCE_COLUMNS if (folder / f"{e}.csv").exists()}


def ingest(
    spark: SparkSession, settings: Settings, batch_dir: str, batch_id: str
) -> dict[str, DataFrame]:
    """Append every file of a batch to its Bronze table; return this batch's rows per entity."""
    landed = {}
    for entity, path in batch_files(batch_dir).items():
        rows = (
            read_source(spark, entity, path)
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_source_file", F.lit(Path(path).name))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        table = settings.path(f"bronze_{entity}")
        # Partitioned by batch: reading back this batch never scans older ones, and a
        # reprocessed batch (--force) replaces its own partition instead of duplicating it
        writer = rows.write.format("delta").partitionBy("_batch_id")
        if delta_io.exists(spark, table):
            writer = writer.mode("overwrite").option("replaceWhere", f"_batch_id = '{batch_id}'")
        writer.save(table)
        landed[entity] = delta_io.read(spark, table).where(F.col("_batch_id") == batch_id)
    return landed
