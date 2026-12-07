"""Customer analytics marts: RFM segmentation and monthly cohort retention.

Customers are identified by customer_unique_id (Olist issues a new customer_id per order).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

LOST = ["canceled", "unavailable"]


def _score(column: str, ascending: bool = True) -> F.Column:
    """1-5 score from the percentile rank. Ties share a score, unlike ntile()."""
    order = F.col(column).asc() if ascending else F.col(column).desc()
    pct = F.percent_rank().over(Window.orderBy(order))
    return F.least(F.floor(pct * 5) + 1, F.lit(5)).cast("int")


def _purchases(orders: DataFrame, customers: DataFrame) -> DataFrame:
    return (
        orders.where(~F.col("order_status").isin(*LOST))
        .join(customers.select("customer_key", "customer_unique_id"), "customer_key")
        .withColumn("order_date", F.to_date(F.col("date_key").cast("string"), "yyyyMMdd"))
    )


def build_rfm(orders: DataFrame, customers: DataFrame) -> DataFrame:
    purchases = _purchases(orders, customers)
    reference = purchases.agg(F.date_add(F.max("order_date"), 1).alias("ref")).first()["ref"]

    rfm = (
        purchases.groupBy("customer_unique_id")
        .agg(
            F.datediff(F.lit(reference), F.max("order_date")).alias("recency_days"),
            F.countDistinct("order_id").alias("frequency"),
            F.round(F.sum("items_value"), 2).alias("monetary"),
        )
        .withColumn("r_score", _score("recency_days", ascending=False))
        .withColumn("m_score", _score("monetary"))
    )

    # Over 95% of Olist customers order once, so a percentile frequency score is
    # meaningless: frequency is scored on its actual value instead.
    f = F.col("frequency")
    rfm = rfm.withColumn("f_score", F.when(f >= 4, 5).when(f == 3, 4).when(f == 2, 3).otherwise(1))

    r, f_score, m = F.col("r_score"), F.col("f_score"), F.col("m_score")
    segment = (
        F.when((f_score >= 3) & (r >= 4), "Champions")
        .when(f_score >= 3, "Loyal - at risk")
        .when((r >= 4) & (m >= 4), "New high spenders")
        .when(r >= 4, "New customers")
        .when(m >= 4, "Lost high spenders")
        .when(r >= 2, "One-time, cooling")
        .otherwise("Lost")
    )
    return rfm.withColumn("rfm_code", F.concat_ws("", "r_score", "f_score", "m_score")).withColumn(
        "rfm_segment", segment
    )


def summarise_rfm(rfm: DataFrame) -> DataFrame:
    total = F.sum("customers").over(Window.partitionBy())
    return (
        rfm.groupBy("rfm_segment")
        .agg(
            F.count("*").alias("customers"),
            F.round(F.avg("recency_days"), 1).alias("avg_recency_days"),
            F.round(F.avg("frequency"), 2).alias("avg_frequency"),
            F.round(F.avg("monetary"), 2).alias("avg_monetary"),
            F.round(F.sum("monetary"), 2).alias("total_monetary"),
        )
        .withColumn("customer_share_pct", F.round(F.col("customers") / total * 100, 2))
    )


def build_cohort_retention(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """Share of each first-purchase cohort that ordered again N months later."""
    activity = (
        _purchases(orders, customers)
        .select("customer_unique_id", F.trunc("order_date", "month").alias("order_month"))
        .distinct()
    )
    first = activity.groupBy("customer_unique_id").agg(F.min("order_month").alias("cohort_month"))
    cohorts = (
        activity.join(first, "customer_unique_id")
        .withColumn(
            "months_since_first", F.months_between("order_month", "cohort_month").cast("int")
        )
        .groupBy("cohort_month", "months_since_first")
        .agg(F.countDistinct("customer_unique_id").alias("active_customers"))
    )
    sizes = cohorts.where("months_since_first = 0").select(
        "cohort_month", F.col("active_customers").alias("cohort_size")
    )
    return cohorts.join(sizes, "cohort_month").withColumn(
        "retention_pct", F.round(F.col("active_customers") / F.col("cohort_size") * 100, 2)
    )
