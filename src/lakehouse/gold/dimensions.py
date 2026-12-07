"""Gold dimensions.

Keys are deterministic hashes of the natural key, so they never change between runs
and facts can be merged incrementally without re-keying.
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse import delta_io
from lakehouse.config import Settings

# dim_customer tracks address history (SCD Type 2) on these attributes
TRACKED = ["zip_prefix", "city", "state"]
OPEN_END = "9999-12-31"


def surrogate_key(*columns: str) -> F.Column:
    return F.xxhash64(*[F.col(c) for c in columns])


# ------------------------------------------------------------------ type 1 dimensions


def build_dim_product(products: DataFrame, translation: DataFrame) -> DataFrame:
    names = translation.select("product_category_name", "category_en")
    return products.join(names, products.category_pt == names.product_category_name, "left").select(
        surrogate_key("product_id").alias("product_key"),
        "product_id",
        # Untranslated categories keep their Portuguese name instead of being lost
        F.coalesce("category_en", "category_pt", F.lit("unknown")).alias("category"),
        "category_pt",
        "photos_qty",
        "weight_g",
        "volume_cm3",
    )


def build_dim_seller(sellers: DataFrame) -> DataFrame:
    return sellers.select(
        surrogate_key("seller_id").alias("seller_key"), "seller_id", "zip_prefix", "city", "state"
    )


def build_dim_date(orders: DataFrame) -> DataFrame:
    """Continuous calendar from the first to the last purchase date."""
    bounds = orders.select(
        F.to_date(F.min("purchase_ts")).alias("lo"), F.to_date(F.max("purchase_ts")).alias("hi")
    )
    day = F.col("full_date")
    return bounds.select(F.explode(F.sequence("lo", "hi")).alias("full_date")).select(
        F.date_format(day, "yyyyMMdd").cast("int").alias("date_key"),
        day,
        F.year(day).alias("year"),
        F.quarter(day).alias("quarter"),
        F.month(day).alias("month"),
        F.date_format(day, "MMMM").alias("month_name"),
        F.date_format(day, "EEEE").alias("day_name"),
        F.dayofweek(day).isin(1, 7).alias("is_weekend"),
    )


# --------------------------------------------------------- dim_customer (SCD Type 2)
# One customer (customer_unique_id) can order from different addresses. Olist gives each
# order its own customer_id, so the address history is rebuilt from orders over time.


def customer_observations(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """One row per order: who bought, from which address, on which day."""
    return (
        orders.select("order_id", "customer_id", "purchase_ts")
        .join(customers.select("customer_id", "customer_unique_id", *TRACKED), "customer_id")
        .withColumn("order_date", F.to_date("purchase_ts"))
    )


def _attrs_hash() -> F.Column:
    return F.xxhash64(*[F.coalesce(F.col(c), F.lit("")) for c in TRACKED])


def bootstrap_dim_customer(observations: DataFrame) -> DataFrame:
    """Build the full address history from all orders (initial load)."""
    by_day = Window.partitionBy("customer_unique_id", "order_date").orderBy(
        F.desc("purchase_ts"), F.desc("order_id")
    )
    daily = (
        observations.withColumn("_r", F.row_number().over(by_day))
        .where("_r = 1")
        .withColumn("_h", _attrs_hash())
    )
    ordered = Window.partitionBy("customer_unique_id").orderBy("order_date")
    versions = (
        daily.withColumn("_prev", F.lag("_h").over(ordered))
        .where(F.col("_prev").isNull() | (F.col("_prev") != F.col("_h")))
        .withColumn("valid_to", F.lead("order_date").over(ordered))
    )
    return versions.select(
        surrogate_key("customer_unique_id", "order_date").alias("customer_key"),
        "customer_unique_id",
        *TRACKED,
        F.col("order_date").alias("valid_from"),
        F.coalesce("valid_to", F.lit(OPEN_END).cast("date")).alias("valid_to"),
        F.col("valid_to").isNull().alias("is_current"),
    )


def customer_snapshot(observations: DataFrame) -> DataFrame:
    """Latest address of each customer in a batch, the day it took effect, and their first order day."""
    customer = Window.partitionBy("customer_unique_id")
    latest = customer.orderBy(F.desc("purchase_ts"), F.desc("order_id"))
    return (
        observations.withColumn("_r", F.row_number().over(latest))
        .withColumn("first_date", F.min("order_date").over(customer))
        .where("_r = 1")
        .select(
            "customer_unique_id",
            *TRACKED,
            F.col("order_date").alias("effective_date"),
            "first_date",
            _attrs_hash().alias("_h"),
        )
    )


def merge_dim_customer(spark: SparkSession, path: str, observations: DataFrame) -> None:
    """Apply a batch to dim_customer with a single Delta MERGE (SCD Type 2).

    A customer whose address changed appears twice in the staged source: once with
    merge_key = customer_unique_id (matches and closes the current version) and once with
    a NULL merge_key (never matches, so it is inserted as the new current version).
    """
    updates = customer_snapshot(observations)
    target = DeltaTable.forPath(spark, path)
    current = target.toDF().where("is_current").withColumn("_h", _attrs_hash())

    changed = (
        updates.alias("u")
        .join(current.alias("c"), "customer_unique_id")
        .where(
            (F.col("u._h") != F.col("c._h"))
            # Late-arriving orders older than the current version do not rewrite history
            & (F.col("u.effective_date") > F.col("c.valid_from"))
        )
        .select("u.*")
    )
    staged = changed.withColumn("merge_key", F.lit(None).cast("string")).unionByName(
        updates.withColumn("merge_key", F.col("customer_unique_id"))
    )

    attrs_differ = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in TRACKED)
    # New version of a changed customer starts on the change day; a new customer's first
    # version starts on their first order.
    valid_from = "CASE WHEN s.merge_key IS NULL THEN s.effective_date ELSE s.first_date END"
    (
        target.alias("t")
        .merge(staged.alias("s"), "t.customer_unique_id = s.merge_key AND t.is_current")
        .whenMatchedUpdate(
            condition=f"({attrs_differ}) AND s.effective_date > t.valid_from",
            set={"is_current": "false", "valid_to": "s.effective_date"},
        )
        .whenNotMatchedInsert(
            values={
                "customer_key": f"xxhash64(s.customer_unique_id, {valid_from})",
                "customer_unique_id": "s.customer_unique_id",
                **{c: f"s.{c}" for c in TRACKED},
                "valid_from": valid_from,
                "valid_to": f"DATE'{OPEN_END}'",
                "is_current": "true",
            }
        )
        .execute()
    )


# ------------------------------------------------------------------------- refresh


def refresh_dimensions(
    spark: SparkSession, settings: Settings, batch: dict[str, DataFrame], full: bool
) -> None:
    """Update the dimensions for one batch (or rebuild them all when full=True)."""
    read = lambda name: delta_io.read(spark, settings.path(name))  # noqa: E731
    translation = read("silver_category_translation")

    products = read("silver_products") if full else batch.get("products")
    if products is not None:
        dim = build_dim_product(products, translation)
        _write(spark, settings, "dim_product", dim, ["product_id"], full)

    sellers = read("silver_sellers") if full else batch.get("sellers")
    if sellers is not None:
        _write(spark, settings, "dim_seller", build_dim_seller(sellers), ["seller_id"], full)

    orders = read("silver_orders")
    delta_io.overwrite(build_dim_date(orders), settings.path("dim_date"), files=1)
    delta_io.register(spark, settings, "dim_date", settings.path("dim_date"))

    path = settings.path("dim_customer")
    customers = read("silver_customers")
    if full or not delta_io.exists(spark, path):
        delta_io.overwrite(bootstrap_dim_customer(customer_observations(orders, customers)), path)
    elif "orders" in batch:
        merge_dim_customer(spark, path, customer_observations(batch["orders"], customers))
    delta_io.register(spark, settings, "dim_customer", path)


def _write(spark, settings, name, df, keys, full) -> None:
    path = settings.path(name)
    if full:
        delta_io.overwrite(df, path)
    else:
        delta_io.upsert(spark, df, path, keys)
    delta_io.register(spark, settings, name, path)
