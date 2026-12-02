"""Customer analytics marts: RFM segmentation and monthly cohort retention."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Orders that generated revenue the customer kept
COMPLETED = ["Delivered", "Processing"]


def _score(column: str, ascending: bool = True) -> F.Column:
    """1-5 score from the percentile rank. Ties share a score, unlike ntile()."""
    order = F.col(column).asc() if ascending else F.col(column).desc()
    pct = F.percent_rank().over(Window.orderBy(order))
    return F.least(F.floor(pct * 5) + 1, F.lit(5)).cast("int")


def build_rfm(silver: DataFrame) -> DataFrame:
    orders = silver.where(F.col("Order_Status").isin(*COMPLETED))
    reference_date = orders.agg(F.date_add(F.max("Order_Date"), 1).alias("ref")).first()["ref"]

    rfm = orders.groupBy("Customer_ID").agg(
        F.datediff(F.lit(reference_date), F.max("Order_Date")).alias("recency_days"),
        F.countDistinct("Order_ID").alias("frequency"),
        F.round(F.sum("Revenue"), 2).alias("monetary"),
    )

    rfm = (
        rfm.withColumn("r_score", _score("recency_days", ascending=False))
        .withColumn("f_score", _score("frequency"))
        .withColumn("m_score", _score("monetary"))
    )

    r, f = F.col("r_score"), F.col("f_score")
    segment = (
        F.when((r >= 4) & (f >= 4), "Champions")
        .when((r >= 3) & (f >= 3), "Loyal Customers")
        .when(r >= 4, "Recent Customers")
        .when(r == 3, "Potential Loyalists")
        .when(f >= 4, "At Risk")
        .when(f == 3, "Need Attention")
        .otherwise("Hibernating")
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
        .orderBy(F.desc("total_monetary"))
    )


def build_cohort_retention(silver: DataFrame) -> DataFrame:
    """Share of each first-purchase cohort that ordered again N months later."""
    activity = (
        silver.where(F.col("Order_Status") != "Cancelled")
        .select("Customer_ID", F.trunc("Order_Date", "month").alias("order_month"))
        .distinct()
    )
    first = activity.groupBy("Customer_ID").agg(F.min("order_month").alias("cohort_month"))

    cohorts = (
        activity.join(first, "Customer_ID")
        .withColumn(
            "months_since_first",
            F.months_between("order_month", "cohort_month").cast("int"),
        )
        .groupBy("cohort_month", "months_since_first")
        .agg(F.countDistinct("Customer_ID").alias("active_customers"))
    )

    sizes = cohorts.where("months_since_first = 0").select(
        "cohort_month", F.col("active_customers").alias("cohort_size")
    )

    return (
        cohorts.join(sizes, "cohort_month")
        .withColumn(
            "retention_pct", F.round(F.col("active_customers") / F.col("cohort_size") * 100, 2)
        )
        .orderBy("cohort_month", "months_since_first")
    )
