"""Silver layer: typed, cleaned and enriched orders (one row per Order_ID)."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

NUMERIC_COLUMNS = {
    "Unit_Price": "double",
    "Quantity": "int",
    "Discount": "double",
    "Revenue": "double",
    "Cost": "double",
    "Profit": "double",
    "Profit_Margin_Percent": "double",
    "Shipping_Cost": "double",
    "Shipping_Days": "int",
}

TEXT_COLUMNS = [
    "Order_ID", "Customer_ID", "Customer_Gender", "Customer_Segment", "Region", "Country",
    "Category", "Sub_Category", "Product_Name", "Shipping_Method", "Payment_Method",
    "Order_Status",
]  # fmt: skip

SILVER_COLUMNS = [
    "Order_ID", "Order_Date", "Year", "Month", "Quarter", "Season",
    "Customer_ID", "Customer_Gender", "Customer_Segment", "Region", "Country",
    "Category", "Sub_Category", "Product_Name", "Unit_Price", "Quantity", "Discount",
    "Revenue", "Cost", "Profit", "Profit_Margin_Percent", "Shipping_Cost", "Shipping_Method",
    "Shipping_Days", "Delivery_Level", "Payment_Method", "Order_Status", "Net_Profit",
    "Is_Returned", "Is_Cancelled", "_batch_id", "_ingested_at",
]  # fmt: skip


def _parse_date(column: str) -> F.Column:
    # Source files have used both ISO and day-first formats
    return F.coalesce(
        F.to_date(F.col(column), "yyyy-MM-dd"),
        F.to_date(F.col(column), "dd/MM/yyyy"),
    )


def _clean_number(column: str) -> F.Column:
    # Remove thousands separators / spaces ("1,234.50" -> "1234.50")
    return F.regexp_replace(F.trim(F.col(column)), "[,\\s]", "")


def _season(month: F.Column) -> F.Column:
    return (
        F.when(month.isin(12, 1, 2), "Winter")
        .when(month.isin(3, 4, 5), "Spring")
        .when(month.isin(6, 7, 8), "Summer")
        .when(month.isNotNull(), "Fall")
    )


def transform(bronze_batch: DataFrame) -> DataFrame:
    """Type, standardise and enrich one Bronze batch. Rows are not filtered here:
    invalid rows are routed to quarantine by the quality step."""
    df = bronze_batch

    for column in TEXT_COLUMNS:
        df = df.withColumn(column, F.trim(F.col(column)))
    for column, dtype in NUMERIC_COLUMNS.items():
        df = df.withColumn(column, _clean_number(column).cast(dtype))

    df = df.withColumn("Order_Date", _parse_date("Order_Date"))

    # Calendar attributes are always derived from Order_Date so they cannot disagree with it
    df = (
        df.withColumn("Year", F.year("Order_Date"))
        .withColumn("Month", F.month("Order_Date"))
        .withColumn("Quarter", F.concat(F.lit("Q"), F.quarter("Order_Date").cast("string")))
        .withColumn("Season", _season(F.col("Month")))
    )

    df = df.withColumn(
        "Profit_Margin_Percent",
        F.coalesce(
            F.col("Profit_Margin_Percent"),
            F.when(F.col("Revenue") != 0, F.round(F.col("Profit") / F.col("Revenue") * 100, 2)),
        ),
    )

    df = (
        df.withColumn("Net_Profit", F.round(F.col("Profit") - F.col("Shipping_Cost"), 2))
        .withColumn("Is_Returned", (F.col("Order_Status") == "Returned").cast("int"))
        .withColumn("Is_Cancelled", (F.col("Order_Status") == "Cancelled").cast("int"))
        .withColumn(
            "Delivery_Level",
            F.when(F.col("Shipping_Days") <= 3, "Fast")
            .when(F.col("Shipping_Days") <= 7, "Normal")
            .when(F.col("Shipping_Days").isNotNull(), "Slow"),
        )
    )

    # A batch may contain several versions of the same order: keep the last one in the file
    latest = Window.partitionBy("Order_ID").orderBy(F.col("_row").desc())
    df = (
        df.withColumn("_row", F.monotonically_increasing_id())
        .withColumn("_rank", F.row_number().over(latest))
        .where(F.col("_rank") == 1)
        .drop("_row", "_rank")
    )

    return df.select(*SILVER_COLUMNS)
