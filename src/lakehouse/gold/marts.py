"""Gold marts: pre-aggregated tables for dashboards, BI tools and MongoDB.

Monthly marts are refreshed incrementally: only the months touched by a batch are
recomputed and swapped in with Delta replaceWhere. All-time marts are small and rebuilt.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import delta_io
from lakehouse.config import Settings
from lakehouse.gold.customer_analytics import build_cohort_retention, build_rfm, summarise_rfm

LOST = ["canceled", "unavailable"]


def _sold(col: str) -> F.Column:
    """Value of orders that were not canceled or unavailable."""
    return F.sum(F.when(~F.col("order_status").isin(*LOST), F.col(col)))


def _order_metrics() -> list[F.Column]:
    delivered = F.col("delivery_days").isNotNull()
    return [
        F.count("*").alias("orders"),
        F.round(_sold("items_value"), 2).alias("revenue"),
        F.round(_sold("freight_value"), 2).alias("freight"),
        F.round(
            _sold("items_value") / F.sum((~F.col("order_status").isin(*LOST)).cast("int")), 2
        ).alias("avg_order_value"),
        F.round(F.avg(F.col("order_status").isin(*LOST).cast("int")) * 100, 2).alias("lost_pct"),
        F.round(F.avg(F.when(delivered, F.col("delivery_days"))), 2).alias("avg_delivery_days"),
        F.round(F.avg(F.when(delivered, F.col("is_late").cast("int"))) * 100, 2).alias("late_pct"),
        F.round(F.avg("review_score"), 2).alias("avg_review"),
    ]


def monthly_marts(read, months: list | None) -> dict[str, DataFrame]:
    orders = read("fact_orders")
    items = read("fact_order_items")
    if months is not None:
        orders = orders.where(F.col("order_month").isin(months))
        items = items.where(F.col("order_month").isin(months))
    customers = read("dim_customer").select("customer_key", "customer_unique_id", "state")
    products = read("dim_product").select("product_key", "category")
    with_customer = orders.join(customers, "customer_key", "left")

    return {
        "mart_monthly_sales": with_customer.groupBy("order_month").agg(
            *_order_metrics(), F.countDistinct("customer_unique_id").alias("customers")
        ),
        "mart_state_monthly": with_customer.groupBy("order_month", "state").agg(*_order_metrics()),
        "mart_category_monthly": items.join(
            orders.select("order_id", "order_status", "review_score"), "order_id"
        )
        .where(~F.col("order_status").isin(*LOST))
        .join(products, "product_key", "left")
        .groupBy("order_month", "category")
        .agg(
            F.count("*").alias("items_sold"),
            F.round(F.sum("price"), 2).alias("revenue"),
            F.countDistinct("seller_key").alias("sellers"),
            F.round(F.avg("review_score"), 2).alias("avg_review"),
        ),
    }


def all_time_marts(read) -> dict[str, DataFrame]:
    orders = read("fact_orders")
    items = read("fact_order_items")
    customers = read("dim_customer").select("customer_key", "customer_unique_id")

    overview = orders.join(customers, "customer_key", "left").agg(
        *_order_metrics(),
        F.countDistinct("customer_unique_id").alias("customers"),
        F.min("order_month").alias("first_month"),
        F.max("order_month").alias("last_month"),
    )

    sellers = (
        items.join(orders.select("order_id", "order_status", "is_late", "review_score"), "order_id")
        .where(~F.col("order_status").isin(*LOST))
        .join(read("dim_seller").select("seller_key", "seller_id", "state"), "seller_key", "left")
        .groupBy("seller_id", "state")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.round(F.sum("price"), 2).alias("revenue"),
            F.round(F.avg(F.col("is_late").cast("int")) * 100, 2).alias("late_pct"),
            F.round(F.avg("review_score"), 2).alias("avg_review"),
        )
    )

    delay = F.col("delay_days")
    bucket = (
        F.when(delay.isNull(), "6. not delivered")
        .when(delay <= -7, "1. 7+ days early")
        .when(delay <= 0, "2. 0-7 days early")
        .when(delay <= 3, "3. 1-3 days late")
        .when(delay <= 7, "4. 4-7 days late")
        .otherwise("5. 8+ days late")
    )
    delivery_vs_review = (
        orders.where(F.col("review_score").isNotNull())
        .withColumn("delivery_bucket", bucket)
        .groupBy("delivery_bucket")
        .agg(
            F.count("*").alias("orders"),
            F.round(F.avg("review_score"), 2).alias("avg_review"),
            F.round(F.avg((F.col("review_score") <= 2).cast("int")) * 100, 2).alias(
                "low_review_pct"
            ),
        )
    )

    rfm = build_rfm(orders, customers)
    return {
        "mart_overview": overview,
        "mart_seller_performance": sellers,
        "mart_delivery_vs_review": delivery_vs_review,
        "mart_rfm_customers": rfm,
        "mart_rfm_segments": summarise_rfm(rfm),
        "mart_cohort_retention": build_cohort_retention(orders, customers),
    }


def refresh_marts(spark: SparkSession, settings: Settings, months: list | None) -> list[str]:
    """months=None rebuilds every monthly mart; otherwise only those months are replaced."""
    read = lambda name: delta_io.read(spark, settings.path(name))  # noqa: E731
    written = []

    for name, df in monthly_marts(read, months).items():
        path = settings.path(name)
        df = df.coalesce(1)  # marts are small: one file each keeps reads fast
        if months is None or not delta_io.exists(spark, path):
            delta_io.overwrite(df, path)
        elif months:
            listed = ", ".join(f"DATE'{m}'" for m in months)
            (
                df.write.format("delta")
                .mode("overwrite")
                .option("replaceWhere", f"order_month IN ({listed})")
                .save(path)
            )
        written.append(name)

    for name, df in all_time_marts(read).items():
        delta_io.overwrite(df, settings.path(name), files=1)
        written.append(name)

    for name in written:
        delta_io.register(spark, settings, name, settings.path(name))
    return written
