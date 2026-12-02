"""Data quality: row-level rules (Silver) and table-level integrity checks (Gold)."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from lakehouse import delta_io
from lakehouse.config import Settings

log = logging.getLogger(__name__)

DQ_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType()),
        T.StructField("batch_id", T.StringType()),
        T.StructField("stage", T.StringType()),
        T.StructField("check_name", T.StringType()),
        T.StructField("failed_rows", T.LongType()),
        T.StructField("total_rows", T.LongType()),
        T.StructField("passed", T.BooleanType()),
        T.StructField("checked_at", T.TimestampType()),
    ]
)


class DataQualityError(RuntimeError):
    pass


@dataclass(frozen=True)
class Rule:
    name: str
    condition: F.Column  # True when the row is valid


def silver_rules(settings: Settings) -> list[Rule]:
    expected_revenue = F.col("Unit_Price") * F.col("Quantity") * (1 - F.col("Discount"))
    return [
        Rule("order_id_not_null", F.col("Order_ID").isNotNull() & (F.col("Order_ID") != "")),
        Rule("order_date_valid", F.col("Order_Date").isNotNull()),
        Rule("customer_id_not_null", F.col("Customer_ID").isNotNull()),
        Rule("product_not_null", F.col("Product_Name").isNotNull()),
        Rule("quantity_positive", F.col("Quantity") > 0),
        Rule("unit_price_positive", F.col("Unit_Price") > 0),
        Rule("discount_in_range", F.col("Discount").between(0, 1)),
        Rule("shipping_days_non_negative", F.col("Shipping_Days") >= 0),
        Rule("order_status_allowed", F.col("Order_Status").isin(*settings.allowed_order_status)),
        Rule(
            "revenue_consistent",
            F.abs(expected_revenue - F.col("Revenue")) <= settings.revenue_tolerance,
        ),
    ]


def split_valid_invalid(df: DataFrame, rules: list[Rule]) -> tuple[DataFrame, DataFrame, dict]:
    """Return (valid rows, quarantined rows with failure reasons, failures per rule)."""
    failures = F.array_compact(
        F.array(*[F.when(~F.coalesce(r.condition, F.lit(False)), F.lit(r.name)) for r in rules])
    )
    checked = df.withColumn("_dq_failures", failures).cache()

    counts_row = checked.select(
        F.count(F.lit(1)).alias("_total"),
        *[
            F.sum(F.array_contains("_dq_failures", r.name).cast("long")).alias(r.name)
            for r in rules
        ],
    ).first()
    counts = {r.name: int(counts_row[r.name] or 0) for r in rules}
    counts["_total"] = int(counts_row["_total"])

    valid = checked.where(F.size("_dq_failures") == 0).drop("_dq_failures")
    invalid = checked.where(F.size("_dq_failures") > 0).withColumn(
        "_quarantined_at", F.current_timestamp()
    )
    return valid, invalid, counts


def record_results(
    spark: SparkSession,
    settings: Settings,
    run_id: str,
    batch_id: str,
    stage: str,
    results: list[tuple[str, int, int]],
) -> None:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [
        (run_id, batch_id, stage, name, int(failed), int(total), failed == 0, now)
        for name, failed, total in results
    ]
    if rows:
        delta_io.append(spark.createDataFrame(rows, DQ_SCHEMA), settings.path("dq_results"))


def gold_checks(spark: SparkSession, settings: Settings) -> list[tuple[str, int, int]]:
    """Integrity checks on the star schema. Each returns (name, failed_rows, total_rows)."""
    read = lambda name: delta_io.read(spark, settings.path(name))  # noqa: E731
    silver = read("silver_orders")
    fact = read("fact_sales")
    customers = read("dim_customer")

    silver_count = silver.count()
    fact_count = fact.count()
    results = [("fact_row_count_matches_silver", abs(fact_count - silver_count), silver_count)]

    duplicates = fact.groupBy("Order_ID").count().where("count > 1").count()
    results.append(("fact_order_id_unique", duplicates, fact_count))

    foreign_keys = {
        "customer_key": ("dim_customer", "customer_key"),
        "product_key": ("dim_product", "product_key"),
        "location_key": ("dim_location", "location_key"),
        "payment_key": ("dim_payment", "payment_key"),
        "shipping_key": ("dim_shipping", "shipping_key"),
        "status_key": ("dim_order_status", "status_key"),
        "date_key": ("dim_date", "date_key"),
    }
    for fk, (dim, pk) in foreign_keys.items():
        keys = read(dim).select(F.col(pk).alias("_pk"))
        orphans = fact.join(keys, fact[fk] == keys["_pk"], "left_anti").count()
        results.append((f"fact_{fk}_has_dimension_row", orphans, fact_count))

    current_versions = (
        customers.where("is_current").groupBy("Customer_ID").count().where("count != 1").count()
    )
    results.append(
        (
            "dim_customer_one_current_version",
            current_versions,
            customers.select("Customer_ID").distinct().count(),
        )
    )

    overlaps = customers.where(F.col("valid_from") >= F.col("valid_to")).count()
    results.append(("dim_customer_valid_range", overlaps, customers.count()))
    return results


def raise_on_failures(results: list[tuple[str, int, int]], settings: Settings) -> None:
    failed = [name for name, bad, _ in results if bad]
    if failed:
        message = "Gold integrity checks failed: " + ", ".join(failed)
        if settings.fail_on_error:
            raise DataQualityError(message)
        log.warning(message)
