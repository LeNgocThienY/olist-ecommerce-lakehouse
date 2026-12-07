"""Data quality: row-level rules on Silver input and integrity checks on Gold.

Each rule has a severity:
* error: the row is invalid and goes to the quarantine table instead of Silver
* warn:  the row is kept, but the number of offending rows is recorded in dq_results
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from lakehouse import delta_io
from lakehouse.config import Settings
from lakehouse.silver import KEYS

log = logging.getLogger(__name__)

ERROR, WARN = "error", "warn"
ORDER_STATUSES = [
    "created", "approved", "invoiced", "processing", "shipped", "delivered", "canceled",
    "unavailable",
]  # fmt: skip

DQ_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType()),
        T.StructField("batch_id", T.StringType()),
        T.StructField("stage", T.StringType()),
        T.StructField("entity", T.StringType()),
        T.StructField("check_name", T.StringType()),
        T.StructField("severity", T.StringType()),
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
    severity: str = ERROR


@dataclass(frozen=True)
class CheckResult:
    entity: str
    name: str
    severity: str
    failed: int
    total: int


def not_null(*columns: str) -> F.Column:
    condition = F.lit(True)
    for column in columns:
        condition = condition & F.col(column).isNotNull()
    return condition


def rules(entity: str) -> list[Rule]:
    c = F.col
    by_entity = {
        "orders": [
            Rule("keys_not_null", not_null("order_id", "customer_id")),
            Rule("purchase_ts_valid", c("purchase_ts").isNotNull()),
            Rule("status_allowed", c("order_status").isin(*ORDER_STATUSES)),
            Rule(
                "delivered_has_delivery_date",
                (c("order_status") != "delivered") | c("delivered_ts").isNotNull(),
                WARN,
            ),
            Rule(
                "delivery_after_purchase",
                c("delivered_ts").isNull() | (c("delivered_ts") >= c("purchase_ts")),
                WARN,
            ),
        ],
        "order_items": [
            Rule("keys_not_null", not_null("order_id", "order_item_id", "product_id", "seller_id")),
            Rule("price_positive", c("price") > 0),
            Rule("freight_non_negative", c("freight_value") >= 0),
        ],
        "customers": [
            Rule("keys_not_null", not_null("customer_id", "customer_unique_id")),
            Rule("state_is_uf_code", c("state").rlike("^[A-Z]{2}$")),
        ],
        "payments": [
            Rule("keys_not_null", not_null("order_id", "payment_sequential")),
            Rule("value_non_negative", c("payment_value") >= 0),
            Rule("installments_positive", c("installments") >= 1, WARN),
            Rule("payment_type_known", c("payment_type") != "not_defined", WARN),
        ],
        "reviews": [
            Rule("keys_not_null", not_null("review_id", "order_id")),
            Rule("score_between_1_and_5", c("review_score").between(1, 5)),
        ],
        "products": [
            Rule("keys_not_null", not_null("product_id")),
            Rule("category_present", c("category_pt").isNotNull(), WARN),
        ],
        "sellers": [Rule("keys_not_null", not_null("seller_id"))],
        "category_translation": [Rule("keys_not_null", not_null("product_category_name"))],
    }
    return by_entity[entity]


def split_valid_invalid(
    entity: str, df: DataFrame
) -> tuple[DataFrame, DataFrame, list[CheckResult]]:
    """Return (rows for Silver, quarantined rows, one result per rule)."""
    entity_rules = rules(entity)
    errors = [r for r in entity_rules if r.severity == ERROR]
    failures = F.array_compact(
        F.array(*[F.when(~F.coalesce(r.condition, F.lit(False)), F.lit(r.name)) for r in errors])
    )
    checked = df.withColumn("_dq_failures", failures)
    for r in entity_rules:
        checked = checked.withColumn(f"_ok_{r.name}", F.coalesce(r.condition, F.lit(False)))
    checked = checked.cache()

    stats = checked.select(
        F.count(F.lit(1)).alias("_total"),
        *[F.sum((~F.col(f"_ok_{r.name}")).cast("long")).alias(r.name) for r in entity_rules],
    ).first()
    total = int(stats["_total"])
    results = [
        CheckResult(entity, r.name, r.severity, int(stats[r.name] or 0), total)
        for r in entity_rules
    ]

    checked = checked.drop(*[f"_ok_{r.name}" for r in entity_rules])
    valid = checked.where(F.size("_dq_failures") == 0).drop("_dq_failures")
    keys = KEYS[entity]
    invalid = checked.where(F.size("_dq_failures") > 0).select(
        F.lit(entity).alias("entity"),
        F.concat_ws("|", *[F.col(k).cast("string") for k in keys]).alias("record_key"),
        F.to_json(F.struct(*[c for c in df.columns if not c.startswith("_")])).alias("record"),
        F.col("_dq_failures").alias("failed_rules"),
        "_batch_id",
        F.current_timestamp().alias("_quarantined_at"),
    )
    return valid, invalid, results


def record_results(
    spark: SparkSession,
    settings: Settings,
    run_id: str,
    batch_id: str,
    stage: str,
    results: list[CheckResult],
) -> None:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [
        (run_id, batch_id, stage, r.entity, r.name, r.severity, r.failed, r.total,
         r.failed == 0, now)
        for r in results
    ]  # fmt: skip
    if rows:
        delta_io.append(spark.createDataFrame(rows, DQ_SCHEMA), settings.path("dq_results"))


def gold_checks(spark: SparkSession, settings: Settings) -> list[CheckResult]:
    """Integrity checks on the star schema after a run."""
    read = lambda name: delta_io.read(spark, settings.path(name))  # noqa: E731
    orders, items = read("silver_orders"), read("silver_order_items")
    fact_orders, fact_items = read("fact_orders"), read("fact_order_items")
    customers = read("dim_customer")
    results = []

    def add(entity, name, failed, total, severity=ERROR):
        results.append(CheckResult(entity, name, severity, int(failed), int(total)))

    n_orders, n_fact_orders = orders.count(), fact_orders.count()
    add("fact_orders", "row_count_matches_silver", abs(n_fact_orders - n_orders), n_orders)
    add("fact_orders", "order_id_unique",
        fact_orders.groupBy("order_id").count().where("count > 1").count(), n_fact_orders)  # fmt: skip

    expected_items = items.join(orders.select("order_id"), "order_id", "left_semi").count()
    n_fact_items = fact_items.count()
    add("fact_order_items", "row_count_matches_silver",
        abs(n_fact_items - expected_items), expected_items)  # fmt: skip
    add("fact_order_items", "key_unique",
        fact_items.groupBy("order_id", "order_item_id").count().where("count > 1").count(),
        n_fact_items)  # fmt: skip

    foreign_keys = [
        (fact_items, "fact_order_items", "customer_key", "dim_customer"),
        (fact_items, "fact_order_items", "product_key", "dim_product"),
        (fact_items, "fact_order_items", "seller_key", "dim_seller"),
        (fact_items, "fact_order_items", "date_key", "dim_date"),
        (fact_orders, "fact_orders", "customer_key", "dim_customer"),
        (fact_orders, "fact_orders", "date_key", "dim_date"),
    ]
    for fact, fact_name, fk, dim in foreign_keys:
        keys = read(dim).select(F.col(fk).alias("_pk"))
        orphans = fact.join(keys, fact[fk] == keys["_pk"], "left_anti").count()
        add(fact_name, f"{fk}_has_dimension_row", orphans, fact.count())

    current = customers.groupBy("customer_unique_id").agg(
        F.sum(F.col("is_current").cast("int")).alias("n")
    )
    add("dim_customer", "one_current_version", current.where("n != 1").count(), current.count())
    add("dim_customer", "valid_range", customers.where("valid_from >= valid_to").count(),
        customers.count())  # fmt: skip

    # Reconciliation: payments should cover items + freight (Olist has known small gaps)
    mismatch = fact_orders.where(
        F.col("payment_value").isNotNull()
        & (F.abs(F.col("payment_value") - F.col("order_value")) > settings.payment_tolerance)
    ).count()
    add("fact_orders", "payments_match_items_plus_freight", mismatch, n_fact_orders, WARN)
    add("fact_orders", "has_payment", fact_orders.where("payment_value IS NULL").count(),
        n_fact_orders, WARN)  # fmt: skip
    return results


def raise_on_failures(results: list[CheckResult], settings: Settings) -> None:
    failed = [f"{r.entity}.{r.name}" for r in results if r.severity == ERROR and r.failed]
    if failed:
        message = "Gold integrity checks failed: " + ", ".join(failed)
        if settings.fail_on_error:
            raise DataQualityError(message)
        log.warning(message)
