"""Gold dimensions. Keys are deterministic hashes of the natural key, so they stay
stable across runs and facts can be merged incrementally."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse import delta_io
from lakehouse.config import Settings


def open_end() -> F.Column:
    return F.to_date(F.lit("9999-12-31"))


def surrogate_key(*columns: str) -> F.Column:
    return F.xxhash64(*[F.col(c) for c in columns])


# ---------------------------------------------------------------- type 1 dimensions


def build_dim_product(silver: DataFrame) -> DataFrame:
    return (
        silver.select("Product_Name", "Category", "Sub_Category")
        .dropDuplicates()
        .withColumn("product_key", surrogate_key("Product_Name", "Category", "Sub_Category"))
        .select("product_key", "Category", "Sub_Category", "Product_Name")
    )


def build_dim_location(silver: DataFrame) -> DataFrame:
    return (
        silver.select("Region", "Country")
        .dropDuplicates()
        .withColumn("location_key", surrogate_key("Region", "Country"))
        .select("location_key", "Region", "Country")
    )


def build_dim_payment(silver: DataFrame) -> DataFrame:
    return (
        silver.select("Payment_Method")
        .dropDuplicates()
        .withColumn("payment_key", surrogate_key("Payment_Method"))
        .select("payment_key", "Payment_Method")
    )


def build_dim_shipping(silver: DataFrame) -> DataFrame:
    return (
        silver.select("Shipping_Method", "Delivery_Level")
        .dropDuplicates()
        .withColumn("shipping_key", surrogate_key("Shipping_Method", "Delivery_Level"))
        .select("shipping_key", "Shipping_Method", "Delivery_Level")
    )


def build_dim_order_status(silver: DataFrame) -> DataFrame:
    return (
        silver.select("Order_Status", "Is_Returned", "Is_Cancelled")
        .dropDuplicates()
        .withColumn("status_key", surrogate_key("Order_Status"))
        .select("status_key", "Order_Status", "Is_Returned", "Is_Cancelled")
    )


def build_dim_date(spark: SparkSession, silver: DataFrame) -> DataFrame:
    """Continuous calendar from the first to the last order date (Kimball date dimension)."""
    bounds = silver.select(F.min("Order_Date").alias("lo"), F.max("Order_Date").alias("hi"))
    days = bounds.select(F.explode(F.sequence("lo", "hi")).alias("full_date"))
    month = F.month("full_date")
    return days.select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        "full_date",
        F.year("full_date").alias("year"),
        F.quarter("full_date").alias("quarter"),
        month.alias("month"),
        F.date_format("full_date", "MMMM").alias("month_name"),
        F.dayofmonth("full_date").alias("day"),
        F.date_format("full_date", "EEEE").alias("day_name"),
        F.dayofweek("full_date").isin(1, 7).alias("is_weekend"),
        F.when(month.isin(12, 1, 2), "Winter")
        .when(month.isin(3, 4, 5), "Spring")
        .when(month.isin(6, 7, 8), "Summer")
        .otherwise("Fall")
        .alias("season"),
    )


# ------------------------------------------------------- dim_customer (SCD Type 2)
# Customer_Segment is tracked as type 2 (a new version per change, with validity dates).
# Customer_Gender is type 1 (latest value overwrites the current version).


def bootstrap_dim_customer(silver: DataFrame) -> DataFrame:
    """Build the full segment history from all orders (initial load)."""
    # One segment per customer and day: the segment on the day's last order
    by_day = Window.partitionBy("Customer_ID", "Order_Date").orderBy(F.col("Order_ID").desc())
    daily = (
        silver.withColumn("_r", F.row_number().over(by_day))
        .where("_r = 1")
        .select("Customer_ID", "Order_Date", "Order_ID", "Customer_Segment", "Customer_Gender")
    )

    ordered = Window.partitionBy("Customer_ID").orderBy("Order_Date")
    changes = (
        daily.withColumn("_prev", F.lag("Customer_Segment").over(ordered))
        .withColumn(
            "_is_change",
            (F.col("_prev").isNull() | (F.col("_prev") != F.col("Customer_Segment"))).cast("int"),
        )
        .where("_is_change = 1")
        .withColumn("valid_to", F.lead("Order_Date").over(ordered))
    )

    latest_gender = (
        daily.withColumn(
            "_r",
            F.row_number().over(Window.partitionBy("Customer_ID").orderBy(F.desc("Order_Date"))),
        )
        .where("_r = 1")
        .select("Customer_ID", F.col("Customer_Gender").alias("_gender"))
    )

    return (
        changes.join(latest_gender, "Customer_ID")
        .select(
            "Customer_ID",
            F.col("_gender").alias("Customer_Gender"),
            "Customer_Segment",
            F.col("Order_Date").alias("valid_from"),
            F.coalesce("valid_to", open_end()).alias("valid_to"),
            F.col("valid_to").isNull().alias("is_current"),
        )
        .withColumn("customer_key", surrogate_key("Customer_ID", "valid_from"))
        .select(
            "customer_key",
            "Customer_ID",
            "Customer_Gender",
            "Customer_Segment",
            "valid_from",
            "valid_to",
            "is_current",
        )  # fmt: skip
    )


def customer_snapshot(batch: DataFrame) -> DataFrame:
    """Latest known attributes of each customer in a batch, with the date they took effect."""
    customer = Window.partitionBy("Customer_ID")
    latest = customer.orderBy(F.desc("Order_Date"), F.desc("Order_ID"))
    return (
        batch.withColumn("_r", F.row_number().over(latest))
        .withColumn("first_date", F.min("Order_Date").over(customer))
        .where("_r = 1")
        .select(
            "Customer_ID",
            "Customer_Gender",
            "Customer_Segment",
            F.col("Order_Date").alias("effective_date"),
            "first_date",
        )
    )


def merge_dim_customer(spark: SparkSession, path: str, batch: DataFrame) -> None:
    """Apply a batch to dim_customer with a single Delta MERGE (SCD Type 2).

    Changed customers appear twice in the staged source: once with merge_key = Customer_ID
    (matches and closes the current version) and once with a NULL merge_key (never matches,
    so it is inserted as the new current version).
    """
    updates = customer_snapshot(batch)
    target = DeltaTable.forPath(spark, path)
    current = target.toDF().where("is_current")

    changed = (
        updates.alias("u")
        .join(current.alias("c"), "Customer_ID")
        .where(
            (F.col("u.Customer_Segment") != F.col("c.Customer_Segment"))
            # Late-arriving orders older than the current version do not rewrite history
            & (F.col("u.effective_date") > F.col("c.valid_from"))
        )
        .select("u.*")
    )

    valid_from = "CASE WHEN s.merge_key IS NULL THEN s.effective_date ELSE s.first_date END"
    staged = changed.withColumn("merge_key", F.lit(None).cast("string")).unionByName(
        updates.withColumn("merge_key", F.col("Customer_ID"))
    )

    (
        target.alias("t")
        .merge(staged.alias("s"), "t.Customer_ID = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(
            condition=(
                "t.Customer_Segment <> s.Customer_Segment AND s.effective_date > t.valid_from"
            ),
            set={"is_current": "false", "valid_to": "s.effective_date"},
        )
        .whenMatchedUpdate(
            condition="t.Customer_Gender <> s.Customer_Gender",
            set={"Customer_Gender": "s.Customer_Gender"},
        )
        # A changed customer's new version starts on the change date; a brand-new
        # customer's first version starts on their first order in the batch.
        .whenNotMatchedInsert(
            values={
                "customer_key": f"xxhash64(s.Customer_ID, {valid_from})",
                "Customer_ID": "s.Customer_ID",
                "Customer_Gender": "s.Customer_Gender",
                "Customer_Segment": "s.Customer_Segment",
                "valid_from": valid_from,
                "valid_to": "DATE'9999-12-31'",
                "is_current": "true",
            }
        )
        .execute()
    )


def refresh_dimensions(
    spark: SparkSession, settings: Settings, silver: DataFrame, batch: DataFrame, initial: bool
) -> None:
    """Rebuild the small type 1 dimensions and apply the batch to dim_customer."""
    builders = {
        "dim_product": build_dim_product(silver),
        "dim_location": build_dim_location(silver),
        "dim_payment": build_dim_payment(silver),
        "dim_shipping": build_dim_shipping(silver),
        "dim_order_status": build_dim_order_status(silver),
        "dim_date": build_dim_date(spark, silver),
    }
    for name, df in builders.items():
        delta_io.overwrite(df, settings.path(name))
        delta_io.register(spark, settings, name, settings.path(name))

    customer_path = settings.path("dim_customer")
    if initial or not delta_io.exists(spark, customer_path):
        delta_io.overwrite(bootstrap_dim_customer(silver), customer_path)
    else:
        merge_dim_customer(spark, customer_path, batch)
    delta_io.register(spark, settings, "dim_customer", customer_path)
