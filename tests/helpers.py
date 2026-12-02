"""Builders for small, readable test inputs."""

import csv
from pathlib import Path

from lakehouse.bronze import SOURCE_COLUMNS


def order(order_id, date, customer="CUST-1", segment="Regular", status="Delivered",
          price=100.0, qty=2, discount=0.0, **overrides):  # fmt: skip
    revenue = round(price * qty * (1 - discount), 2)
    row = {
        "Order_ID": order_id, "Order_Date": date, "Year": date[:4], "Month": "1",
        "Quarter": "Q1", "Season": "Winter", "Customer_ID": customer,
        "Customer_Gender": "Female", "Customer_Segment": segment, "Region": "Asia",
        "Country": "Japan", "Category": "Electronics", "Sub_Category": "Phones",
        "Product_Name": "Phone X", "Unit_Price": price, "Quantity": qty,
        "Discount": discount, "Revenue": revenue, "Cost": round(revenue * 0.7, 2),
        "Profit": round(revenue * 0.3, 2), "Profit_Margin_%": 30.0, "Shipping_Cost": 5.0,
        "Shipping_Method": "Express", "Shipping_Days": 4, "Payment_Method": "PayPal",
        "Order_Status": status,
    }  # fmt: skip
    row.update(overrides)
    return {k: (None if row[k] is None else str(row[k])) for k in SOURCE_COLUMNS}


def write_csv(path: Path, rows: list[dict]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=SOURCE_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return str(path)


def bronze_df(spark, rows: list[dict], batch_id="b1"):
    from pyspark.sql import functions as F

    from lakehouse.bronze import SOURCE_SCHEMA

    return (
        spark.createDataFrame(rows, SOURCE_SCHEMA)
        .withColumnRenamed("Profit_Margin_%", "Profit_Margin_Percent")
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingested_at", F.current_timestamp())
    )
