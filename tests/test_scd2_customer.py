from datetime import date

from helpers import bronze_df, order

from lakehouse import delta_io, silver
from lakehouse.gold.dimensions import bootstrap_dim_customer, merge_dim_customer
from lakehouse.gold.facts import build_fact_sales

OPEN = date(9999, 12, 31)


def _silver(spark, rows, batch="b1"):
    return silver.transform(bronze_df(spark, rows, batch))


def test_bootstrap_builds_one_version_per_segment_change(spark):
    rows = [
        order("1", "2023-01-01", segment="New"),
        order("2", "2023-02-01", segment="New"),
        order("3", "2023-06-01", segment="Regular"),
        order("4", "2023-09-01", segment="VIP"),
    ]
    dim = bootstrap_dim_customer(_silver(spark, rows)).orderBy("valid_from").collect()

    assert [(r.Customer_Segment, r.valid_from, r.valid_to, r.is_current) for r in dim] == [
        ("New", date(2023, 1, 1), date(2023, 6, 1), False),
        ("Regular", date(2023, 6, 1), date(2023, 9, 1), False),
        ("VIP", date(2023, 9, 1), OPEN, True),
    ]


def test_merge_closes_current_version_and_adds_new_customers(spark, settings):
    path = settings.path("dim_customer")
    initial = [order("1", "2024-01-10", customer="C1", segment="New"),
               order("2", "2024-01-11", customer="C2", segment="Regular")]  # fmt: skip
    delta_io.overwrite(bootstrap_dim_customer(_silver(spark, initial)), path)

    batch = _silver(spark, [
        order("3", "2024-02-01", customer="C1", segment="Regular"),   # upgrade -> new version
        order("4", "2024-02-02", customer="C2", segment="Regular"),   # unchanged
        order("5", "2024-02-03", customer="C3", segment="New"),       # new customer
    ], "b2")  # fmt: skip
    merge_dim_customer(spark, path, batch)

    dim = delta_io.read(spark, path)
    c1 = dim.where("Customer_ID = 'C1'").orderBy("valid_from").collect()
    assert [(r.Customer_Segment, r.valid_to, r.is_current) for r in c1] == [
        ("New", date(2024, 2, 1), False),
        ("Regular", OPEN, True),
    ]
    assert dim.where("Customer_ID = 'C2'").count() == 1
    assert dim.where("Customer_ID = 'C3' AND is_current").count() == 1

    # Re-applying the same batch is a no-op
    merge_dim_customer(spark, path, batch)
    assert delta_io.read(spark, path).count() == dim.count()


def test_fact_uses_customer_version_valid_on_order_date(spark, settings):
    rows = [order("old", "2024-01-10", segment="New"),
            order("new", "2024-05-10", segment="VIP")]  # fmt: skip
    orders = _silver(spark, rows)
    dim = bootstrap_dim_customer(orders)
    fact = {r.Order_ID: r.customer_key for r in build_fact_sales(orders, dim).collect()}
    keys = {r.Customer_Segment: r.customer_key for r in dim.collect()}

    assert fact["old"] == keys["New"]
    assert fact["new"] == keys["VIP"]
