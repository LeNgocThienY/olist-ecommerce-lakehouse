"""Builders for small, readable source rows (all values are strings, as in the CSVs)."""

import csv
from pathlib import Path

from lakehouse.bronze import SOURCE_COLUMNS

DEFAULT_TS = "2018-01-10 10:00:00"


def order(order_id, customer_id, purchase=DEFAULT_TS, status="delivered", delivered=None,
          estimated="2018-01-25 00:00:00", **extra):  # fmt: skip
    if delivered is None and status == "delivered":
        delivered = "2018-01-20 12:00:00"
    return _row("orders", {
        "order_id": order_id, "customer_id": customer_id, "order_status": status,
        "order_purchase_timestamp": purchase, "order_approved_at": purchase,
        "order_delivered_carrier_date": purchase if status in ("shipped", "delivered") else "",
        "order_delivered_customer_date": delivered or "",
        "order_estimated_delivery_date": estimated, **extra,
    })  # fmt: skip


def item(order_id, n=1, product="P1", seller="S1", price=100.0, freight=10.0):
    return _row("order_items", {
        "order_id": order_id, "order_item_id": n, "product_id": product, "seller_id": seller,
        "shipping_limit_date": DEFAULT_TS, "price": price, "freight_value": freight,
    })  # fmt: skip


def customer(customer_id, unique_id, zip_prefix="1001", city="sao paulo", state="SP"):
    return _row("customers", {
        "customer_id": customer_id, "customer_unique_id": unique_id,
        "customer_zip_code_prefix": zip_prefix, "customer_city": city, "customer_state": state,
    })  # fmt: skip


def payment(order_id, value=110.0, seq=1, kind="credit_card", installments=1):
    return _row("payments", {
        "order_id": order_id, "payment_sequential": seq, "payment_type": kind,
        "payment_installments": installments, "payment_value": value,
    })  # fmt: skip


def review(review_id, order_id, score=5, date="2018-01-21 00:00:00"):
    return _row("reviews", {
        "review_id": review_id, "order_id": order_id, "review_score": score,
        "review_creation_date": date, "review_answer_timestamp": date,
    })  # fmt: skip


def product(product_id="P1", category="beleza_saude"):
    return _row("products", {"product_id": product_id, "product_category_name": category})


def seller(seller_id="S1"):
    return _row("sellers", {"seller_id": seller_id, "seller_zip_code_prefix": "2002",
                            "seller_city": "rio de janeiro", "seller_state": "RJ"})  # fmt: skip


def translation():
    return [_row("category_translation", {"product_category_name": "beleza_saude",
                                          "product_category_name_english": "health_beauty"})]  # fmt: skip


def _row(entity, values):
    return {c: (None if values.get(c) in (None, "") else str(values[c]))
            for c in SOURCE_COLUMNS[entity]}  # fmt: skip


def write_batch(folder: Path, **entities: list[dict]) -> str:
    folder.mkdir(parents=True, exist_ok=True)
    for entity, rows in entities.items():
        with (folder / f"{entity}.csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=SOURCE_COLUMNS[entity])
            writer.writeheader()
            writer.writerows(rows)
    return str(folder)


def bronze_df(spark, entity, rows, batch_id="b1"):
    from pyspark.sql import functions as F

    from lakehouse.bronze import schema

    return (
        spark.createDataFrame(rows, schema(entity))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingested_at", F.current_timestamp())
    )
