"""Download the Olist Brazilian e-commerce dataset and replay it as monthly extracts.

Olist publishes a single snapshot (orders from Sep 2016 to Oct 2018). To exercise an
incremental pipeline, the snapshot is cut into the files a source system would have
exported at the end of each month:

* ``2017_12``: initial extract with everything purchased up to 31 Dec 2017
* ``2018_01`` ... ``2018_10``: one extract per month containing
    - orders purchased that month, with their items, payments and customers
    - older orders whose status changed that month (e.g. shipped -> delivered),
      re-exported with their state as of the end of the month
    - reviews written that month (reviews arrive weeks after the order)
    - products and sellers referenced for the first time

An order's state at a cutoff is rebuilt from its own timestamps: dates after the cutoff
are cleared and the status is derived from the last milestone reached. Nothing is
invented; every value comes from the original files.

Usage:
    python scripts/prepare_olist.py                 # download + split into data/batches
    python scripts/prepare_olist.py --raw-dir DIR   # use already downloaded CSVs
"""

from __future__ import annotations

import argparse
import urllib.request
from pathlib import Path

import pandas as pd

SOURCE = "https://raw.githubusercontent.com/olist/work-at-olist-data/master/datasets"
FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}
MILESTONES = [
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
]
INITIAL_CUTOFF = "2017-12"
LAST_MONTH = "2018-10"


def download(raw_dir: Path) -> None:
    raw_dir.mkdir(parents=True, exist_ok=True)
    for name in FILES.values():
        target = raw_dir / name
        if target.exists():
            continue
        print(f"Downloading {name}")
        # Download to a temporary name first, so an interrupted download is not mistaken
        # for a complete file on the next run
        partial = target.with_suffix(".part")
        urllib.request.urlretrieve(f"{SOURCE}/{name}", partial)
        partial.replace(target)


def load(raw_dir: Path) -> dict[str, pd.DataFrame]:
    data = {key: pd.read_csv(raw_dir / name, dtype=str, keep_default_na=False)
            for key, name in FILES.items()}  # fmt: skip
    translation = data["category_translation"]
    translation.columns = [c.lstrip("﻿") for c in translation.columns]
    return data


def state_at(orders: pd.DataFrame, cutoff: pd.Timestamp) -> pd.DataFrame:
    """Orders as a source system would have exported them at the cutoff."""
    out = orders.copy()
    cleared = pd.Series(False, index=out.index)
    for column in MILESTONES:
        ts = pd.to_datetime(out[column], errors="coerce")
        cleared |= ts > cutoff
        out.loc[ts > cutoff, column] = ""

    # Only orders whose later milestones were cleared get an earlier status; anything else
    # (including source anomalies such as "delivered" without a delivery date) is kept as is.
    delivered = out.order_delivered_customer_date != ""
    shipped = out.order_delivered_carrier_date != ""
    approved = out.order_approved_at != ""
    out.loc[cleared & ~delivered & shipped, "order_status"] = "shipped"
    out.loc[cleared & ~shipped & approved, "order_status"] = "approved"
    out.loc[cleared & ~approved, "order_status"] = "created"
    return out


def month_end(month: str) -> pd.Timestamp:
    return pd.Period(month, "M").end_time


def split(data: dict[str, pd.DataFrame], out_dir: Path) -> None:
    orders = data["orders"]
    purchase = pd.to_datetime(orders.order_purchase_timestamp)
    review_date = pd.to_datetime(data["reviews"].review_creation_date)
    seen_products: set[str] = set()
    seen_sellers: set[str] = set()

    months = [INITIAL_CUTOFF] + [str(p) for p in pd.period_range("2018-01", LAST_MONTH, freq="M")]
    previous_cutoff = None
    for month in months:
        cutoff = month_end(month)
        if previous_cutoff is None:
            new = purchase <= cutoff
            changed = pd.Series(False, index=orders.index)
            new_reviews = review_date <= cutoff
        else:
            new = (purchase > previous_cutoff) & (purchase <= cutoff)
            # Older orders that reached a new milestone during the month
            hit = pd.Series(False, index=orders.index)
            for column in MILESTONES:
                ts = pd.to_datetime(orders[column], errors="coerce")
                hit |= (ts > previous_cutoff) & (ts <= cutoff)
            changed = hit & (purchase <= previous_cutoff)
            new_reviews = (review_date > previous_cutoff) & (review_date <= cutoff)

        batch_orders = state_at(orders[new | changed], cutoff)
        new_ids = set(orders.loc[new, "order_id"])
        items = data["order_items"][data["order_items"].order_id.isin(new_ids)]
        customer_ids = set(orders.loc[new, "customer_id"])

        products = data["products"][
            data["products"].product_id.isin(set(items.product_id) - seen_products)
        ]
        sellers = data["sellers"][
            data["sellers"].seller_id.isin(set(items.seller_id) - seen_sellers)
        ]
        seen_products |= set(products.product_id)
        seen_sellers |= set(sellers.seller_id)

        batch = {
            "orders": batch_orders,
            "order_items": items,
            "customers": data["customers"][data["customers"].customer_id.isin(customer_ids)],
            "payments": data["payments"][data["payments"].order_id.isin(new_ids)],
            "reviews": data["reviews"][new_reviews],
            "products": products,
            "sellers": sellers,
        }
        if previous_cutoff is None:
            batch["category_translation"] = data["category_translation"]

        target = out_dir / month.replace("-", "_")
        target.mkdir(parents=True, exist_ok=True)
        for entity, frame in batch.items():
            frame.to_csv(target / f"{entity}.csv", index=False)
        print(
            f"{target.name}: {new.sum():>6} new orders, {changed.sum():>5} updated, "
            f"{len(items):>6} items, {new_reviews.sum():>5} reviews"
        )
        previous_cutoff = cutoff


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--raw-dir", default="data/raw/olist")
    parser.add_argument("--out", default="data/batches")
    args = parser.parse_args()

    raw_dir = Path(args.raw_dir)
    download(raw_dir)
    split(load(raw_dir), Path(args.out))


if __name__ == "__main__":
    main()
