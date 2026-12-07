import importlib.util
from pathlib import Path

import pandas as pd

spec = importlib.util.spec_from_file_location(
    "prepare_olist", Path(__file__).resolve().parents[1] / "scripts" / "prepare_olist.py"
)
prepare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(prepare)


def _orders(**overrides):
    row = {
        "order_id": "O1", "customer_id": "C1", "order_status": "delivered",
        "order_purchase_timestamp": "2018-01-28 10:00:00",
        "order_approved_at": "2018-01-28 11:00:00",
        "order_delivered_carrier_date": "2018-01-30 09:00:00",
        "order_delivered_customer_date": "2018-02-06 15:00:00",
        "order_estimated_delivery_date": "2018-02-20 00:00:00",
    }  # fmt: skip
    row.update(overrides)
    return pd.DataFrame([row])


def test_state_at_rebuilds_status_from_timestamps():
    jan = prepare.state_at(_orders(), prepare.month_end("2018-01")).iloc[0]
    assert jan.order_status == "shipped"
    assert jan.order_delivered_customer_date == ""

    feb = prepare.state_at(_orders(), prepare.month_end("2018-02")).iloc[0]
    assert feb.order_status == "delivered"


def test_state_at_keeps_source_anomalies():
    # A "delivered" order without a delivery date is a source problem, not a replay artefact
    odd = _orders(order_delivered_customer_date="")
    assert prepare.state_at(odd, prepare.month_end("2018-03")).iloc[0].order_status == "delivered"
