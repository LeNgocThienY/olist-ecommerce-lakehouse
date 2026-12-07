from datetime import date, datetime

from helpers import bronze_df, customer, order, payment

from lakehouse import quality, silver


def test_orders_are_typed_and_keyed_by_month(spark):
    rows = [order("O1", "C1", purchase="2018-03-05 08:30:00", status="DELIVERED")]
    out = silver.transform("orders", bronze_df(spark, "orders", rows)).first()

    assert out.purchase_ts == datetime(2018, 3, 5, 8, 30)
    assert out.order_status == "delivered"
    assert out.order_month == date(2018, 3, 1)
    assert out.estimated_date == date(2018, 1, 25)


def test_zip_prefix_keeps_leading_zeros(spark):
    rows = [customer("C1", "U1", zip_prefix="1001", city="SAO PAULO", state="sp")]
    out = silver.transform("customers", bronze_df(spark, "customers", rows)).first()
    assert (out.zip_prefix, out.city, out.state) == ("01001", "Sao Paulo", "SP")


def test_last_row_wins_for_duplicated_key(spark):
    rows = [order("O1", "C1", status="shipped"), order("O1", "C1", status="delivered")]
    out = silver.transform("orders", bronze_df(spark, "orders", rows)).collect()
    assert len(out) == 1 and out[0].order_status == "delivered"


def test_errors_are_quarantined_and_warnings_only_counted(spark):
    rows = [
        order("GOOD", "C1"),
        order("NO_CUSTOMER", None),
        order("BAD_STATUS", "C1", status="lost"),
        order("NO_DATE", "C1", purchase="not a date"),
        order("DELIVERED_NO_DATE", "C1", status="delivered", delivered=""),
    ]
    rows[-1]["order_delivered_customer_date"] = None
    typed = silver.transform("orders", bronze_df(spark, "orders", rows))
    valid, invalid, results = quality.split_valid_invalid("orders", typed)

    assert sorted(r.order_id for r in valid.collect()) == ["DELIVERED_NO_DATE", "GOOD"]
    reasons = {r.record_key: r.failed_rules for r in invalid.collect()}
    assert reasons == {
        "NO_CUSTOMER": ["keys_not_null"],
        "BAD_STATUS": ["status_allowed"],
        "NO_DATE": ["purchase_ts_valid"],
    }
    by_name = {r.name: r for r in results}
    assert by_name["delivered_has_delivery_date"].severity == "warn"
    assert by_name["delivered_has_delivery_date"].failed == 1
    assert by_name["status_allowed"].failed == 1 and by_name["status_allowed"].total == 5


def test_payment_warnings_do_not_drop_rows(spark):
    rows = [payment("O1", installments=0), payment("O2", kind="not_defined")]
    typed = silver.transform("payments", bronze_df(spark, "payments", rows))
    valid, invalid, results = quality.split_valid_invalid("payments", typed)
    assert valid.count() == 2 and invalid.count() == 0
    assert {r.name: r.failed for r in results}["installments_positive"] == 1
