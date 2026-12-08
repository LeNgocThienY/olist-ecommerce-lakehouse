"""End-to-end: initial load, incremental batch with updates, late data and a bad row."""

import dataclasses

import pytest
from helpers import (
    customer,
    item,
    order,
    payment,
    product,
    review,
    seller,
    translation,
    write_batch,
)
from pyspark.sql.utils import AnalysisException

from lakehouse import delta_io
from lakehouse.pipeline import run_batch


def _batches(tmp_path):
    initial = write_batch(
        tmp_path / "2018_01",
        category_translation=translation(),
        products=[product("P1"), product("P2", category="pc_gamer")],
        sellers=[seller("S1")],
        customers=[customer("C1", "U1", state="SP"), customer("C2", "U2", state="MG")],
        orders=[
            order("O1", "C1", purchase="2018-01-10 10:00:00", status="shipped"),
            order("O2", "C2", purchase="2018-01-12 10:00:00"),
        ],
        order_items=[item("O1", 1, "P1"), item("O2", 1, "P2", price=50, freight=5)],
        payments=[payment("O1", 110.0), payment("O2", 55.0)],
    )
    update = write_batch(
        tmp_path / "2018_02",
        customers=[customer("C3", "U1", state="RJ")],  # U1 moved
        orders=[
            # O1 delivered late (estimated 25 Jan) -> status update of an older order
            order("O1", "C1", purchase="2018-01-10 10:00:00", delivered="2018-02-03 10:00:00"),
            order("O3", "C3", purchase="2018-02-05 10:00:00", status="processing"),
        ],
        order_items=[item("O3", 1, "P1"), item("O3", 2, "P1", price=0)],  # 2nd line invalid
        payments=[payment("O3", 110.0)],
        reviews=[review("R1", "O1", score=1, date="2018-02-04 00:00:00")],  # late review
    )
    return initial, update


def test_initial_then_incremental_run(spark, settings, tmp_path):
    initial, update = _batches(tmp_path)

    first = run_batch(spark, settings, initial)
    assert first.mode == "initial" and first.rows_quarantined == 0

    second = run_batch(spark, settings, update)
    assert second.mode == "incremental"
    assert second.rows_quarantined == 1
    assert second.orders_affected == 2  # O1 (status + review) and O3

    read = lambda name: delta_io.read(spark, settings.path(name))  # noqa: E731
    o1 = read("fact_orders").where("order_id = 'O1'").first()
    assert (o1.order_status, o1.is_late, o1.review_score) == ("delivered", True, 1.0)
    assert read("fact_orders").count() == 3
    assert read("fact_order_items").count() == 3
    assert read("quarantine").first().failed_rules == ["price_positive"]

    u1 = read("dim_customer").where("customer_unique_id = 'U1'").orderBy("valid_from").collect()
    assert [(v.state, v.is_current) for v in u1] == [("SP", False), ("RJ", True)]

    categories = {r.category for r in read("dim_product").collect()}
    assert categories == {"health_beauty", "pc_gamer"}  # untranslated name is kept

    gold = read("dq_results").where("stage = 'gold' AND severity = 'error'")
    assert gold.where("NOT passed").count() == 0

    assert run_batch(spark, settings, update) is None  # idempotent: skipped

    # --force reprocesses the batch without duplicating Bronze or quarantined rows
    bronze_rows = read("bronze_orders").count()
    assert run_batch(spark, settings, update, force=True).rows_quarantined == 1
    assert read("bronze_orders").count() == bronze_rows
    assert read("quarantine").count() == 1
    assert read("fact_orders").count() == 3


def test_incremental_gold_equals_full_rebuild(spark, settings, tmp_path):
    initial, update = _batches(tmp_path)
    full = dataclasses.replace(settings, base_path=str(tmp_path / "full"), gold_mode="full")
    for s in (settings, full):
        run_batch(spark, s, initial)
        run_batch(spark, s, update)

    for table in ["fact_orders", "fact_order_items", "dim_customer", "mart_monthly_sales",
                  "mart_state_monthly", "mart_category_monthly", "mart_rfm_customers"]:  # fmt: skip
        a = delta_io.read(spark, settings.path(table))
        b = delta_io.read(spark, full.path(table)).select(*a.columns)
        assert a.exceptAll(b).count() == 0 and b.exceptAll(a).count() == 0, table


def test_silver_rejects_writes_with_wrong_schema(spark, settings, tmp_path):
    initial, _ = _batches(tmp_path)
    run_batch(spark, settings, initial)
    bad = spark.createDataFrame([("X", "not-a-number")], ["order_id", "purchase_ts"])
    with pytest.raises(AnalysisException):
        delta_io.append(bad, settings.path("silver_orders"))
