"""Bronze layer: land source files as-is, with ingestion metadata."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from lakehouse import delta_io
from lakehouse.config import Settings

SOURCE_COLUMNS = [
    "Order_ID", "Order_Date", "Year", "Month", "Quarter", "Season",
    "Customer_ID", "Customer_Gender", "Customer_Segment", "Region", "Country",
    "Category", "Sub_Category", "Product_Name", "Unit_Price", "Quantity", "Discount",
    "Revenue", "Cost", "Profit", "Profit_Margin_%", "Shipping_Cost", "Shipping_Method",
    "Shipping_Days", "Payment_Method", "Order_Status",
]  # fmt: skip

# Everything is read as string: typing and validation happen in Silver,
# so a malformed value never breaks ingestion and the raw value is kept for audit.
SOURCE_SCHEMA = StructType([StructField(c, StringType(), True) for c in SOURCE_COLUMNS])


def read_source(spark: SparkSession, input_path: str) -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("mode", "PERMISSIVE")
        .schema(SOURCE_SCHEMA)
        .csv(input_path)
    )


def ingest(spark: SparkSession, settings: Settings, input_path: str, batch_id: str) -> DataFrame:
    """Append one source file to Bronze and return the rows of this batch."""
    batch = (
        read_source(spark, input_path)
        .withColumnRenamed("Profit_Margin_%", "Profit_Margin_Percent")
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
    )
    delta_io.append(batch, settings.path("bronze_orders"))
    return delta_io.read(spark, settings.path("bronze_orders")).where(
        F.col("_batch_id") == batch_id
    )
