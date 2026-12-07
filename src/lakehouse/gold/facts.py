"""Gold facts, both partitioned by order_month.

fact_order_items  one row per order line (product, seller, price, freight).
                  Order lines never change once sold, so new lines are insert-only.
fact_orders       one row per order (status, payment, delivery, review).
                  Orders change over time (status, delivery date, late reviews), so the
                  orders touched by a batch are recomputed and MERGEd.
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import delta_io
from lakehouse.config import Settings
from lakehouse.gold.dimensions import surrogate_key


def _customer_key(orders: DataFrame, customers: DataFrame, dim_customer: DataFrame) -> DataFrame:
    """order_id -> customer_key of the address version valid on the purchase date (SCD2)."""
    versions = dim_customer.select("customer_key", "customer_unique_id", "valid_from", "valid_to")
    o = orders.select("order_id", "customer_id", F.to_date("purchase_ts").alias("d")).join(
        customers.select("customer_id", "customer_unique_id"), "customer_id"
    )
    return o.join(
        versions,
        (o.customer_unique_id == versions.customer_unique_id)
        & (o.d >= versions.valid_from)
        & (o.d < versions.valid_to),
        "left",
    ).select("order_id", "customer_key")


def build_fact_order_items(
    items: DataFrame, orders: DataFrame, customers: DataFrame, dim_customer: DataFrame
) -> DataFrame:
    keys = _customer_key(orders, customers, dim_customer)
    o = orders.select("order_id", "purchase_ts", "order_month")
    return (
        items.join(o, "order_id")
        .join(keys, "order_id", "left")
        .select(
            "order_id",
            "order_item_id",
            "order_month",
            F.date_format("purchase_ts", "yyyyMMdd").cast("int").alias("date_key"),
            "customer_key",
            surrogate_key("product_id").alias("product_key"),
            surrogate_key("seller_id").alias("seller_key"),
            "price",
            "freight_value",
        )
    )


def build_fact_orders(
    orders: DataFrame,
    items: DataFrame,
    payments: DataFrame,
    reviews: DataFrame,
    customers: DataFrame,
    dim_customer: DataFrame,
) -> DataFrame:
    """One row per order for the given orders (all lines, payments and reviews included)."""
    ids = orders.select("order_id")
    line_totals = (
        items.join(ids, "order_id", "left_semi")
        .groupBy("order_id")
        .agg(
            F.count("*").alias("item_count"),
            F.round(F.sum("price"), 2).alias("items_value"),
            F.round(F.sum("freight_value"), 2).alias("freight_value"),
        )
    )
    paid = (
        payments.join(ids, "order_id", "left_semi")
        .groupBy("order_id")
        .agg(
            F.round(F.sum("payment_value"), 2).alias("payment_value"),
            # Main payment method = the one that paid the most
            F.max_by("payment_type", "payment_value").alias("payment_type"),
            F.max("installments").alias("installments"),
        )
    )
    reviewed = (
        reviews.join(ids, "order_id", "left_semi")
        .groupBy("order_id")
        .agg(F.round(F.avg("review_score"), 2).alias("review_score"))
    )
    keys = _customer_key(orders, customers, dim_customer)

    days = lambda end, start: F.round(  # noqa: E731
        (F.unix_timestamp(end) - F.unix_timestamp(start)) / 86400, 2
    )
    estimated_end = F.to_timestamp(F.date_add("estimated_date", 1))  # end of the promised day
    return (
        orders.join(line_totals, "order_id", "left")
        .join(paid, "order_id", "left")
        .join(reviewed, "order_id", "left")
        .join(keys, "order_id", "left")
        .select(
            "order_id",
            "order_month",
            F.date_format("purchase_ts", "yyyyMMdd").cast("int").alias("date_key"),
            "customer_key",
            "order_status",
            F.coalesce("item_count", F.lit(0)).alias("item_count"),
            "items_value",
            "freight_value",
            F.round(F.col("items_value") + F.col("freight_value"), 2).alias("order_value"),
            "payment_value",
            "payment_type",
            "installments",
            days("delivered_ts", "purchase_ts").alias("delivery_days"),
            days(estimated_end, "purchase_ts").alias("promised_days"),
            days("delivered_ts", estimated_end).alias("delay_days"),
            F.when(F.col("delivered_ts").isNotNull(), F.col("delivered_ts") > estimated_end).alias(
                "is_late"
            ),
            "review_score",
        )
    )


def _months_condition(months: list) -> str:
    listed = ", ".join(f"DATE'{m}'" for m in months)
    return f"t.order_month IN ({listed})"


def merge_facts(spark: SparkSession, settings: Settings, affected_orders: DataFrame | None) -> list:
    """Update both facts for the affected orders (None = rebuild everything).

    Returns the order months that were touched, for the incremental marts.
    """
    read = lambda name: delta_io.read(spark, settings.path(name))  # noqa: E731
    orders, items = read("silver_orders"), read("silver_order_items")
    customers, dim_customer = read("silver_customers"), read("dim_customer")

    if affected_orders is not None:
        orders = orders.join(affected_orders, "order_id", "left_semi")
    orders = orders.cache()
    months = sorted(r.order_month for r in orders.select("order_month").distinct().collect())

    fact_orders = build_fact_orders(
        orders, items, read("silver_payments"), read("silver_reviews"), customers, dim_customer
    )
    new_items = build_fact_order_items(
        items.join(orders.select("order_id"), "order_id", "left_semi"),
        orders,
        customers,
        dim_customer,
    )

    for name, df, keys, insert_only in [
        ("fact_orders", fact_orders, ["order_id"], False),
        ("fact_order_items", new_items, ["order_id", "order_item_id"], True),
    ]:
        path = settings.path(name)
        if affected_orders is None or not delta_io.exists(spark, path):
            (
                df.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .partitionBy("order_month")
                .save(path)
            )
            # A MERGE then marks replaced rows as deleted instead of rewriting their files,
            # so a batch that updates a few orders writes a few rows, not whole months
            spark.sql(
                f"ALTER TABLE delta.`{path}` "
                "SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
            )
        else:
            # The month predicate lets Delta skip every partition the batch did not touch
            condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
            condition += f" AND {_months_condition(months)}"
            merge = DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), condition)
            if not insert_only:
                merge = merge.whenMatchedUpdateAll()
            merge.whenNotMatchedInsertAll().execute()
        delta_io.register(spark, settings, name, path)

    orders.unpersist()
    return months
