from datetime import date

from lakehouse.gold.customer_analytics import build_cohort_retention, build_rfm


def _facts(spark, rows):
    return spark.createDataFrame(
        rows,
        "order_id string, customer_key long, date_key int, order_status string, items_value double",
    )


def _customers(spark, n):
    return spark.createDataFrame(
        [(i, f"U{i}") for i in range(n)], "customer_key long, customer_unique_id string"
    )


def test_rfm_segments(spark):
    rows = [(f"r{i}", 0, 20180801 + i, "delivered", 300.0) for i in range(3)]  # repeat, recent
    rows += [("old", 1, 20170101, "delivered", 20.0)]  # once, long ago
    rows += [("cxl", 1, 20180820, "canceled", 999.0)]  # ignored
    rows += [(f"m{i}", 2 + i, 20180301, "delivered", 50.0) for i in range(6)]
    rfm = {
        r.customer_unique_id: r
        for r in build_rfm(_facts(spark, rows), _customers(spark, 8)).collect()
    }

    assert rfm["U0"].frequency == 3 and rfm["U0"].rfm_segment == "Champions"
    assert rfm["U1"].frequency == 1 and rfm["U1"].rfm_segment == "Lost"


def test_cohort_retention(spark):
    rows = [("a1", 0, 20180105, "delivered", 1.0), ("b1", 1, 20180120, "delivered", 1.0),
            ("a2", 0, 20180302, "delivered", 1.0)]  # fmt: skip
    out = build_cohort_retention(_facts(spark, rows), _customers(spark, 2)).collect()
    table = {(r.cohort_month, r.months_since_first): r for r in out}
    assert table[(date(2018, 1, 1), 0)].cohort_size == 2
    assert table[(date(2018, 1, 1), 2)].retention_pct == 50.0
