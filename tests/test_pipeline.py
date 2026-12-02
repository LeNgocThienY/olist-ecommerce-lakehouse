"""End-to-end: initial load, incremental batch with updates and bad rows, idempotency."""

import pytest
from helpers import order, write_csv
from pyspark.sql.utils import AnalysisException

from lakehouse import delta_io
from lakehouse.pipeline import run_batch


def test_initial_then_incremental_run(spark, settings, tmp_path):
    initial = write_csv(tmp_path / "initial.csv", [
        order("O1", "2024-01-01", customer="C1", segment="New", status="Processing"),
        order("O2", "2024-01-02", customer="C2"),
        order("O3", "2024-01-03", customer="C1", segment="New"),
    ])  # fmt: skip
    first = run_batch(spark, settings, initial)
    assert first.mode == "initial" and first.silver_rows_after == 3

    batch = write_csv(tmp_path / "batch_2.csv", [
        order("O1", "2024-01-01", customer="C1", segment="New", status="Delivered"),  # update
        order("O4", "2024-02-01", customer="C1", segment="Regular"),                  # upgrade
        order("O5", "2024-02-02", customer="C9"),                                     # new
        order("BAD", "2024-02-03", qty=0),                                            # invalid
    ])  # fmt: skip
    second = run_batch(spark, settings, batch)
    assert second.mode == "incremental"
    assert (second.valid_rows, second.quarantined_rows, second.silver_rows_after) == (3, 1, 5)

    silver = delta_io.read(spark, settings.path("silver_orders"))
    assert silver.where("Order_ID = 'O1'").first().Order_Status == "Delivered"
    assert delta_io.read(spark, settings.path("fact_sales")).count() == 5
    assert delta_io.read(spark, settings.path("silver_quarantine")).count() == 1

    customers = delta_io.read(spark, settings.path("dim_customer"))
    assert customers.where("Customer_ID = 'C1'").count() == 2

    gold_checks = delta_io.read(spark, settings.path("dq_results")).where("stage = 'gold'")
    assert gold_checks.where("NOT passed").count() == 0

    # The same batch is skipped the second time
    assert run_batch(spark, settings, batch) is None


def test_silver_rejects_writes_with_wrong_schema(spark, settings, tmp_path):
    run_batch(spark, settings, write_csv(tmp_path / "b.csv", [order("O1", "2024-01-01")]))
    bad = spark.createDataFrame([("X", "not-a-number")], ["Order_ID", "Revenue"])
    with pytest.raises(AnalysisException):
        delta_io.append(bad, settings.path("silver_orders"))
