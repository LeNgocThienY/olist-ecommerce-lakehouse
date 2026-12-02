"""Generate an incremental batch of orders to exercise the pipeline.

A batch contains:
  * new orders from existing and brand-new customers
  * segment upgrades for some returning customers (drives SCD Type 2 in dim_customer)
  * status updates for orders that were still "Processing" (drives the Silver MERGE)
  * a few deliberately broken rows (routed to quarantine by the quality rules)

Usage:
    python scripts/generate_batch.py --month 2025-01 --orders 250 --out data/incoming
"""

from __future__ import annotations

import argparse
import calendar
from pathlib import Path

import numpy as np
import pandas as pd

SEGMENT_UPGRADE = {"New": "Regular", "Regular": "Premium", "Premium": "VIP"}
SHIPPING_DAYS = {"Overnight": (1, 4), "Express": (3, 9), "Standard": (6, 18), "Economy": (10, 25)}


def _seasons(month: int) -> str:
    return {12: "Winter", 1: "Winter", 2: "Winter", 3: "Spring", 4: "Spring", 5: "Spring",
            6: "Summer", 7: "Summer", 8: "Summer"}.get(month, "Fall")  # fmt: skip


def generate(seed_df: pd.DataFrame, history: list[pd.DataFrame], month: str, n_orders: int,
             rng: np.random.Generator) -> pd.DataFrame:  # fmt: skip
    year, mon = map(int, month.split("-"))
    days_in_month = calendar.monthrange(year, mon)[1]
    known = pd.concat([seed_df, *history], ignore_index=True)

    # Latest known segment per customer
    latest = known.sort_values("Order_Date").groupby("Customer_ID").tail(1).set_index("Customer_ID")

    margin = (seed_df.Profit / seed_df.Revenue).clip(0.05, 0.6)

    rows = []
    for i in range(n_orders):
        returning = rng.random() < 0.7
        if returning:
            cid = rng.choice(latest.index)
            prev = latest.loc[cid]
            gender, segment = prev.Customer_Gender, prev.Customer_Segment
            if rng.random() < 0.15 and segment in SEGMENT_UPGRADE:
                segment = SEGMENT_UPGRADE[segment]
        else:
            cid = f"CUST-{rng.integers(20000, 99999):05d}"
            gender, segment = rng.choice(["Male", "Female"]), "New"

        # Product, price and basket size follow a real order from the seed data
        template = seed_df.iloc[int(rng.integers(len(seed_df)))]
        unit_price = round(float(template.Unit_Price * rng.uniform(0.95, 1.05)), 2)
        quantity = int(template.Quantity)
        discount = float(template.Discount)
        revenue = round(unit_price * quantity * (1 - discount), 2)
        cost = round(revenue * (1 - float(rng.choice(margin))), 2)
        profit = round(revenue - cost, 2)
        ship = rng.choice(list(SHIPPING_DAYS))
        country = seed_df.sample(1, random_state=int(rng.integers(1e9))).iloc[0]
        day = int(rng.integers(1, days_in_month + 1))

        rows.append({
            "Order_ID": f"ORD-{year}{mon:02d}-{i + 1:05d}",
            "Order_Date": f"{year}-{mon:02d}-{day:02d}",
            "Year": year, "Month": mon, "Quarter": f"Q{(mon - 1) // 3 + 1}",
            "Season": _seasons(mon),
            "Customer_ID": cid, "Customer_Gender": gender, "Customer_Segment": segment,
            "Region": country.Region, "Country": country.Country,
            "Category": template.Category, "Sub_Category": template.Sub_Category,
            "Product_Name": template.Product_Name,
            "Unit_Price": unit_price, "Quantity": quantity, "Discount": discount,
            "Revenue": revenue, "Cost": cost, "Profit": profit,
            "Profit_Margin_%": round(profit / revenue * 100, 2) if revenue else 0,
            "Shipping_Cost": round(float(rng.uniform(2, 100)), 2), "Shipping_Method": ship,
            "Shipping_Days": int(rng.integers(*SHIPPING_DAYS[ship])),
            "Payment_Method": rng.choice(seed_df.Payment_Method.unique()),
            "Order_Status": rng.choice(["Delivered", "Processing", "Returned", "Cancelled"],
                                       p=[0.65, 0.15, 0.12, 0.08]),
        })  # fmt: skip
    batch = pd.DataFrame(rows)

    # Status updates for older orders that were still processing
    processing = known[(known.Order_Status == "Processing") & ~known.Order_ID.str.contains("BAD")]
    updates = processing.sample(min(30, len(processing)), random_state=int(rng.integers(1e9)))
    updates = updates.assign(
        Order_Status=rng.choice(["Delivered", "Returned", "Cancelled"], len(updates),
                                p=[0.8, 0.12, 0.08])
    )  # fmt: skip

    # Broken rows: the quality rules must catch each of these
    bad = batch.sample(5, random_state=int(rng.integers(1e9))).copy()
    bad["Order_ID"] = [f"ORD-{year}{mon:02d}-BAD{i}" for i in range(5)]
    bad.iloc[0, bad.columns.get_loc("Quantity")] = -2
    bad.iloc[1, bad.columns.get_loc("Order_Date")] = "not-a-date"
    bad.iloc[2, bad.columns.get_loc("Order_Status")] = "Lost"
    bad.iloc[3, bad.columns.get_loc("Revenue")] = bad.iloc[3]["Revenue"] * 3
    bad.iloc[4, bad.columns.get_loc("Customer_ID")] = None

    out = pd.concat([batch, updates[batch.columns], bad], ignore_index=True)
    return out.sample(frac=1, random_state=int(rng.integers(1e9))).reset_index(drop=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seed-file", default="data/raw/EcommerceSalesDataset.csv")
    parser.add_argument("--month", required=True, help="YYYY-MM")
    parser.add_argument("--orders", type=int, default=250)
    parser.add_argument("--out", default="data/incoming")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    seed_df = pd.read_csv(args.seed_file)
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    history = [pd.read_csv(p) for p in sorted(out_dir.glob("orders_*.csv"))
               if p.stem < f"orders_{args.month.replace('-', '_')}"]  # fmt: skip

    year, mon = map(int, args.month.split("-"))
    rng = np.random.default_rng(args.seed + year * 100 + mon)
    batch = generate(seed_df, history, args.month, args.orders, rng)
    path = out_dir / f"orders_{year}_{mon:02d}.csv"
    batch.to_csv(path, index=False)
    print(f"Wrote {len(batch)} rows to {path}")


if __name__ == "__main__":
    main()
