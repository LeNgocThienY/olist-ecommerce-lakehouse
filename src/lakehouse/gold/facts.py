"""Gold fact table: one row per order line, merged incrementally on Order_ID."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import delta_io
from lakehouse.config import Settings
from lakehouse.gold.dimensions import surrogate_key


def build_fact_sales(orders: DataFrame, dim_customer: DataFrame) -> DataFrame:
    """Resolve dimension keys for the given orders.

    The customer key is a point-in-time lookup: each order gets the customer version
    that was valid on its Order_Date (SCD Type 2), so history is reported as it was.
    """
    customers = dim_customer.select("customer_key", "Customer_ID", "valid_from", "valid_to")
    joined = orders.alias("o").join(
        customers.alias("c"),
        (F.col("o.Customer_ID") == F.col("c.Customer_ID"))
        & (F.col("o.Order_Date") >= F.col("c.valid_from"))
        & (F.col("o.Order_Date") < F.col("c.valid_to")),
        "left",
    )

    return joined.select(
        F.col("o.Order_ID").alias("Order_ID"),
        F.date_format("o.Order_Date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("c.customer_key").alias("customer_key"),
        surrogate_key("o.Product_Name", "o.Category", "o.Sub_Category").alias("product_key"),
        surrogate_key("o.Region", "o.Country").alias("location_key"),
        surrogate_key("o.Payment_Method").alias("payment_key"),
        surrogate_key("o.Shipping_Method", "o.Delivery_Level").alias("shipping_key"),
        surrogate_key("o.Order_Status").alias("status_key"),
        "o.Unit_Price",
        "o.Quantity",
        "o.Discount",
        "o.Revenue",
        "o.Cost",
        "o.Profit",
        "o.Profit_Margin_Percent",
        "o.Shipping_Cost",
        "o.Shipping_Days",
        "o.Net_Profit",
        F.col("o._batch_id").alias("_batch_id"),
    )


def merge_fact_sales(spark: SparkSession, settings: Settings, orders: DataFrame) -> None:
    dim_customer = delta_io.read(spark, settings.path("dim_customer"))
    fact = build_fact_sales(orders, dim_customer)
    path = settings.path("fact_sales")
    delta_io.upsert(spark, fact, path, keys=["Order_ID"])
    delta_io.register(spark, settings, "fact_sales", path)
