"""Gold marts: pre-aggregated tables for dashboards and BI tools."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import delta_io
from lakehouse.config import Settings
from lakehouse.gold.customer_analytics import build_cohort_retention, build_rfm, summarise_rfm


def _sales_metrics() -> list[F.Column]:
    return [
        F.countDistinct("Order_ID").alias("total_orders"),
        F.sum("Quantity").alias("total_quantity"),
        F.round(F.sum("Revenue"), 2).alias("total_revenue"),
        F.round(F.sum("Profit"), 2).alias("total_profit"),
        F.round(F.sum("Net_Profit"), 2).alias("total_net_profit"),
        F.round(F.sum("Profit") / F.sum("Revenue") * 100, 2).alias("profit_margin_pct"),
    ]


def build_marts(silver: DataFrame) -> dict[str, DataFrame]:
    overview = silver.agg(
        *_sales_metrics(),
        F.countDistinct("Customer_ID").alias("total_customers"),
        F.round(F.avg("Revenue"), 2).alias("avg_order_value"),
        F.round(F.avg("Is_Returned") * 100, 2).alias("return_rate_pct"),
        F.round(F.avg("Is_Cancelled") * 100, 2).alias("cancel_rate_pct"),
        F.round(F.avg("Shipping_Days"), 2).alias("avg_shipping_days"),
        F.min("Order_Date").alias("first_order_date"),
        F.max("Order_Date").alias("last_order_date"),
    )

    monthly = (
        silver.withColumn("month_start", F.trunc("Order_Date", "month"))
        .groupBy("month_start", "Year", "Month")
        .agg(*_sales_metrics(), F.countDistinct("Customer_ID").alias("active_customers"))
        .orderBy("month_start")
    )

    return {
        "mart_overview": overview,
        "mart_monthly_sales": monthly,
        "mart_sales_by_region": silver.groupBy("Region").agg(*_sales_metrics()),
        "mart_sales_by_country": silver.groupBy("Region", "Country").agg(*_sales_metrics()),
        "mart_sales_by_category": silver.groupBy("Category", "Sub_Category").agg(*_sales_metrics()),
        "mart_top_products": silver.groupBy("Product_Name", "Category")
        .agg(*_sales_metrics())
        .orderBy(F.desc("total_revenue"))
        .limit(20),
        "mart_payment_methods": silver.groupBy("Payment_Method").agg(*_sales_metrics()),
        "mart_shipping_performance": silver.groupBy("Shipping_Method", "Delivery_Level").agg(
            F.count("*").alias("total_orders"),
            F.round(F.avg("Shipping_Days"), 2).alias("avg_shipping_days"),
            F.round(F.avg("Shipping_Cost"), 2).alias("avg_shipping_cost"),
            F.round(F.avg("Is_Returned") * 100, 2).alias("return_rate_pct"),
        ),
        "mart_order_status": silver.groupBy("Order_Status").agg(*_sales_metrics()),
        "mart_customer_segments": silver.groupBy("Customer_Segment").agg(
            *_sales_metrics(), F.round(F.avg("Revenue"), 2).alias("avg_order_value")
        ),
    }


def refresh_marts(spark: SparkSession, settings: Settings, silver: DataFrame) -> list[str]:
    marts = build_marts(silver)
    rfm = build_rfm(silver)
    marts["mart_rfm_customers"] = rfm
    marts["mart_rfm_segments"] = summarise_rfm(rfm)
    marts["mart_cohort_retention"] = build_cohort_retention(silver)

    for name, df in marts.items():
        delta_io.overwrite(df, settings.path(name))
        delta_io.register(spark, settings, name, settings.path(name))
    return list(marts)
