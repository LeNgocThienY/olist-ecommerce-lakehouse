from helpers import bronze_df, order

from lakehouse import silver
from lakehouse.gold.customer_analytics import build_cohort_retention, build_rfm


def test_rfm_scores_and_segments(spark):
    rows = []
    # Frequent, recent, big spender
    for i in range(6):
        rows.append(order(f"vip{i}", f"2024-12-{10 + i}", customer="VIP", price=500))
    # One small order long ago
    rows.append(order("old", "2022-01-01", customer="OLD", price=10))
    # Cancelled orders do not count
    rows.append(order("cxl", "2024-12-20", customer="OLD", status="Cancelled"))
    for i in range(8):
        rows.append(order(f"m{i}", f"2024-0{1 + i % 9}-01", customer=f"MID{i}", price=50))

    rfm = {r.Customer_ID: r for r in build_rfm(silver.transform(bronze_df(spark, rows))).collect()}

    assert rfm["VIP"].frequency == 6 and rfm["VIP"].r_score == 5 and rfm["VIP"].m_score == 5
    assert rfm["VIP"].rfm_segment == "Champions"
    assert rfm["OLD"].frequency == 1 and rfm["OLD"].r_score == 1
    assert rfm["OLD"].rfm_segment == "Hibernating"


def test_cohort_retention(spark):
    rows = [
        order("1", "2024-01-05", customer="A"),
        order("2", "2024-01-20", customer="B"),
        order("3", "2024-03-02", customer="A"),
    ]
    out = build_cohort_retention(silver.transform(bronze_df(spark, rows))).collect()
    table = {(str(r.cohort_month), r.months_since_first): r for r in out}

    assert table[("2024-01-01", 0)].cohort_size == 2
    assert table[("2024-01-01", 2)].active_customers == 1
    assert table[("2024-01-01", 2)].retention_pct == 50.0
