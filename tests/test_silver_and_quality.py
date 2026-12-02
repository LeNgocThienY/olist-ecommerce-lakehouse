from datetime import date

from helpers import bronze_df, order

from lakehouse import quality, silver


def test_transform_parses_both_date_formats_and_derives_columns(spark):
    rows = [order("A", "2024-03-05"), order("B", "05/03/2024", status="Returned")]
    out = {r.Order_ID: r for r in silver.transform(bronze_df(spark, rows)).collect()}

    assert out["A"].Order_Date == date(2024, 3, 5)
    assert out["B"].Order_Date == date(2024, 3, 5)
    assert out["A"].Season == "Spring" and out["A"].Quarter == "Q1" and out["A"].Month == 3
    assert out["B"].Is_Returned == 1 and out["A"].Is_Returned == 0
    assert out["A"].Delivery_Level == "Normal"
    assert out["A"].Net_Profit == round(60.0 - 5.0, 2)


def test_transform_keeps_last_version_of_duplicated_order(spark):
    rows = [order("A", "2024-01-01", status="Processing"), order("A", "2024-01-01")]
    out = silver.transform(bronze_df(spark, rows)).collect()
    assert len(out) == 1 and out[0].Order_Status == "Delivered"


def test_thousands_separator_is_cleaned(spark):
    row = order("A", "2024-01-01", price=1500, qty=1)
    row["Unit_Price"], row["Revenue"] = "1,500.00", "1,500.00"
    out = silver.transform(bronze_df(spark, [row])).first()
    assert out.Unit_Price == 1500.0 and out.Revenue == 1500.0


def test_quality_rules_quarantine_bad_rows_with_reasons(spark, settings):
    rows = [
        order("GOOD", "2024-01-01"),
        order("NEG", "2024-01-01", qty=-1),
        order("DATE", "not-a-date"),
        order("STATUS", "2024-01-01", status="Lost"),
        order("REV", "2024-01-01", Revenue="9999"),
    ]
    typed = silver.transform(bronze_df(spark, rows))
    valid, invalid, counts = quality.split_valid_invalid(typed, quality.silver_rules(settings))

    assert [r.Order_ID for r in valid.collect()] == ["GOOD"]
    reasons = {r.Order_ID: set(r._dq_failures) for r in invalid.collect()}
    assert "quantity_positive" in reasons["NEG"]
    assert reasons["DATE"] == {"order_date_valid"}
    assert reasons["STATUS"] == {"order_status_allowed"}
    assert reasons["REV"] == {"revenue_consistent"}
    assert counts["_total"] == 5 and counts["order_status_allowed"] == 1
