"""Silver layer: typed and standardised entities, one row per business key."""

from __future__ import annotations

from collections.abc import Callable

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Business key of each Silver table (MERGE condition and de-duplication key)
KEYS = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "customers": ["customer_id"],
    "payments": ["order_id", "payment_sequential"],
    "reviews": ["review_id", "order_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "category_translation": ["product_category_name"],
}

META = ["_batch_id", "_ingested_at"]


def _str(column: str) -> F.Column:
    value = F.trim(F.col(column))
    return F.when(value == "", None).otherwise(value)


def _ts(column: str) -> F.Column:
    return F.to_timestamp(_str(column), "yyyy-MM-dd HH:mm:ss")


def _num(column: str, dtype: str) -> F.Column:
    return _str(column).cast(dtype)


def orders(df: DataFrame) -> DataFrame:
    purchase = _ts("order_purchase_timestamp")
    return df.select(
        _str("order_id").alias("order_id"),
        _str("customer_id").alias("customer_id"),
        F.lower(_str("order_status")).alias("order_status"),
        purchase.alias("purchase_ts"),
        _ts("order_approved_at").alias("approved_ts"),
        _ts("order_delivered_carrier_date").alias("carrier_ts"),
        _ts("order_delivered_customer_date").alias("delivered_ts"),
        F.to_date(_str("order_estimated_delivery_date")).alias("estimated_date"),
        F.trunc(purchase, "month").alias("order_month"),
        *META,
    )


def order_items(df: DataFrame) -> DataFrame:
    return df.select(
        _str("order_id").alias("order_id"),
        _num("order_item_id", "int").alias("order_item_id"),
        _str("product_id").alias("product_id"),
        _str("seller_id").alias("seller_id"),
        _ts("shipping_limit_date").alias("shipping_limit_ts"),
        _num("price", "double").alias("price"),
        _num("freight_value", "double").alias("freight_value"),
        *META,
    )


def customers(df: DataFrame) -> DataFrame:
    return df.select(
        _str("customer_id").alias("customer_id"),
        _str("customer_unique_id").alias("customer_unique_id"),
        # Zip prefixes are codes, not numbers: keep leading zeros
        F.lpad(_str("customer_zip_code_prefix"), 5, "0").alias("zip_prefix"),
        F.initcap(_str("customer_city")).alias("city"),
        F.upper(_str("customer_state")).alias("state"),
        *META,
    )


def payments(df: DataFrame) -> DataFrame:
    return df.select(
        _str("order_id").alias("order_id"),
        _num("payment_sequential", "int").alias("payment_sequential"),
        F.lower(_str("payment_type")).alias("payment_type"),
        _num("payment_installments", "int").alias("installments"),
        _num("payment_value", "double").alias("payment_value"),
        *META,
    )


def reviews(df: DataFrame) -> DataFrame:
    return df.select(
        _str("review_id").alias("review_id"),
        _str("order_id").alias("order_id"),
        _num("review_score", "int").alias("review_score"),
        (_str("review_comment_message").isNotNull()).alias("has_comment"),
        F.to_date(_ts("review_creation_date")).alias("review_date"),
        _ts("review_answer_timestamp").alias("answer_ts"),
        *META,
    )


def products(df: DataFrame) -> DataFrame:
    return df.select(
        _str("product_id").alias("product_id"),
        _str("product_category_name").alias("category_pt"),
        _num("product_photos_qty", "int").alias("photos_qty"),
        _num("product_weight_g", "double").alias("weight_g"),
        (
            _num("product_length_cm", "double")
            * _num("product_height_cm", "double")
            * _num("product_width_cm", "double")
        ).alias("volume_cm3"),
        *META,
    )


def sellers(df: DataFrame) -> DataFrame:
    return df.select(
        _str("seller_id").alias("seller_id"),
        F.lpad(_str("seller_zip_code_prefix"), 5, "0").alias("zip_prefix"),
        F.initcap(_str("seller_city")).alias("city"),
        F.upper(_str("seller_state")).alias("state"),
        *META,
    )


def category_translation(df: DataFrame) -> DataFrame:
    return df.select(
        _str("product_category_name").alias("product_category_name"),
        _str("product_category_name_english").alias("category_en"),
        *META,
    )


TRANSFORMS: dict[str, Callable[[DataFrame], DataFrame]] = {
    "orders": orders,
    "order_items": order_items,
    "customers": customers,
    "payments": payments,
    "reviews": reviews,
    "products": products,
    "sellers": sellers,
    "category_translation": category_translation,
}


def transform(entity: str, bronze_batch: DataFrame) -> DataFrame:
    """Type one Bronze batch and keep the last row per business key.

    Rows are not filtered here: invalid rows are routed to quarantine by the quality step.
    """
    typed = TRANSFORMS[entity](bronze_batch)
    last = Window.partitionBy(*KEYS[entity]).orderBy(F.col("_row").desc())
    return (
        typed.withColumn("_row", F.monotonically_increasing_id())
        .withColumn("_rank", F.row_number().over(last))
        .where("_rank = 1")
        .drop("_row", "_rank")
    )
