from datetime import date

from helpers import bronze_df, customer, item, order, payment, review

from lakehouse import delta_io, silver
from lakehouse.gold.dimensions import (
    bootstrap_dim_customer,
    customer_observations,
    merge_dim_customer,
)
from lakehouse.gold.facts import build_fact_orders

OPEN = date(9999, 12, 31)


def _silver(spark, entity, rows, batch="b1"):
    return silver.transform(entity, bronze_df(spark, entity, rows, batch))


def _observations(spark, orders, customers):
    return customer_observations(
        _silver(spark, "orders", orders), _silver(spark, "customers", customers)
    )


def test_bootstrap_builds_a_version_per_address_change(spark):
    obs = _observations(
        spark,
        [order("O1", "C1", purchase="2017-01-05 10:00:00"),
         order("O2", "C2", purchase="2017-03-05 10:00:00"),
         order("O3", "C3", purchase="2017-06-05 10:00:00")],
        [customer("C1", "U1", city="campinas"),
         customer("C2", "U1", city="campinas"),     # same address: no new version
         customer("C3", "U1", city="santos")],
    )  # fmt: skip
    dim = bootstrap_dim_customer(obs).orderBy("valid_from").collect()
    assert [(r.city, r.valid_from, r.valid_to, r.is_current) for r in dim] == [
        ("Campinas", date(2017, 1, 5), date(2017, 6, 5), False),
        ("Santos", date(2017, 6, 5), OPEN, True),
    ]


def test_merge_closes_old_version_and_inserts_new_customers(spark, settings):
    path = settings.path("dim_customer")
    initial = _observations(spark, [order("O1", "C1", purchase="2017-01-05 10:00:00")],
                            [customer("C1", "U1", state="SP")])  # fmt: skip
    delta_io.overwrite(bootstrap_dim_customer(initial), path)

    batch = _observations(
        spark,
        [order("O2", "C2", purchase="2017-02-01 10:00:00"),
         order("O3", "C3", purchase="2017-02-02 10:00:00")],
        [customer("C2", "U1", state="RJ"),            # moved -> new version
         customer("C3", "U2", state="MG")],           # brand-new customer
    )  # fmt: skip
    merge_dim_customer(spark, path, batch)
    dim = delta_io.read(spark, path)

    u1 = dim.where("customer_unique_id = 'U1'").orderBy("valid_from").collect()
    assert [(r.state, r.valid_to, r.is_current) for r in u1] == [
        ("SP", date(2017, 2, 1), False),
        ("RJ", OPEN, True),
    ]
    assert dim.where("customer_unique_id = 'U2' AND is_current").count() == 1

    merge_dim_customer(spark, path, batch)  # re-applying the batch changes nothing
    assert delta_io.read(spark, path).count() == 3


def test_fact_orders_metrics_and_point_in_time_customer(spark):
    orders = _silver(spark, "orders", [
        order("OLD", "C1", purchase="2017-01-05 10:00:00", delivered="2017-01-30 10:00:00",
              estimated="2017-01-20 00:00:00"),
        order("NEW", "C2", purchase="2017-06-05 10:00:00", delivered="2017-06-10 10:00:00",
              estimated="2017-06-20 00:00:00"),
    ])  # fmt: skip
    customers = _silver(spark, "customers", [customer("C1", "U1", state="SP"),
                                             customer("C2", "U1", state="RJ")])  # fmt: skip
    items = _silver(spark, "order_items", [item("OLD", 1, price=50, freight=5),
                                           item("OLD", 2, price=30, freight=5),
                                           item("NEW", 1, price=100, freight=10)])  # fmt: skip
    payments = _silver(spark, "payments", [payment("OLD", 90.0), payment("NEW", 110.0)])
    reviews = _silver(spark, "reviews", [review("R1", "OLD", 1), review("R2", "NEW", 5)])
    dim = bootstrap_dim_customer(customer_observations(orders, customers))

    facts = {r.order_id: r for r in
             build_fact_orders(orders, items, payments, reviews, customers, dim).collect()}  # fmt: skip
    keys = {r.state: r.customer_key for r in dim.collect()}

    old = facts["OLD"]
    assert (old.item_count, old.items_value, old.freight_value, old.order_value) == (2, 80, 10, 90)
    assert old.is_late is True and old.review_score == 1
    assert facts["NEW"].is_late is False
    assert old.customer_key == keys["SP"] and facts["NEW"].customer_key == keys["RJ"]
