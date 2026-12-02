"""Streamlit dashboard over the Gold and ops Delta tables.

Reads Delta tables directly with delta-rs (no Spark needed):
    streamlit run dashboard/app.py
"""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from deltalake import DeltaTable

BASE = Path(os.getenv("LAKEHOUSE_BASE_PATH", "lakehouse"))

st.set_page_config(page_title="E-commerce Lakehouse", layout="wide")


@st.cache_data(ttl=60)
def load(relative: str) -> pd.DataFrame:
    path = BASE / relative
    if not (path / "_delta_log").exists():
        return pd.DataFrame()
    return DeltaTable(str(path)).to_pyarrow_table().to_pandas()


def money(value: float) -> str:
    return f"${value / 1e6:,.2f}M" if abs(value) >= 1e6 else f"${value:,.0f}"


overview = load("gold/mart_overview")
if overview.empty:
    st.error(f"No Gold tables found under '{BASE}'. Run the pipeline first (see README).")
    st.stop()

o = overview.iloc[0]
st.title("Global E-commerce Lakehouse")
st.caption(
    f"Orders from {o.first_order_date} to {o.last_order_date} · source: Delta tables in `{BASE}`"
)

tab_sales, tab_customers, tab_ops = st.tabs(["Sales", "Customers", "Pipeline & data quality"])

# ------------------------------------------------------------------ sales
with tab_sales:
    k = st.columns(6)
    k[0].metric("Revenue", money(o.total_revenue))
    k[1].metric("Net profit", money(o.total_net_profit))
    k[2].metric("Orders", f"{o.total_orders:,}")
    k[3].metric("Customers", f"{o.total_customers:,}")
    k[4].metric("Profit margin", f"{o.profit_margin_pct:.1f}%")
    k[5].metric("Return rate", f"{o.return_rate_pct:.1f}%")

    monthly = load("gold/mart_monthly_sales").sort_values("month_start")
    fig = px.line(monthly, x="month_start", y=["total_revenue", "total_profit"], markers=True,
                  labels={"value": "USD", "month_start": "", "variable": ""},
                  title="Monthly revenue and profit")  # fmt: skip
    st.plotly_chart(fig, use_container_width=True)

    left, right = st.columns(2)
    region = load("gold/mart_sales_by_region").sort_values("total_revenue")
    left.plotly_chart(
        px.bar(region, x="total_revenue", y="Region", orientation="h",
               title="Revenue by region", labels={"total_revenue": "USD", "Region": ""}),
        use_container_width=True,
    )  # fmt: skip
    category = load("gold/mart_sales_by_category")
    right.plotly_chart(
        px.treemap(category, path=["Category", "Sub_Category"], values="total_revenue",
                   color="profit_margin_pct", color_continuous_scale="Blues",
                   title="Revenue by category (colour = profit margin %)"),
        use_container_width=True,
    )  # fmt: skip

    st.subheader("Top products")
    st.dataframe(
        load("gold/mart_top_products")[["Product_Name", "Category", "total_orders",
                                         "total_revenue", "profit_margin_pct"]],
        hide_index=True, use_container_width=True,
    )  # fmt: skip

# -------------------------------------------------------------- customers
with tab_customers:
    segments = load("gold/mart_rfm_segments")
    left, right = st.columns([3, 2])
    left.plotly_chart(
        px.bar(segments.sort_values("total_monetary"), x="total_monetary", y="rfm_segment",
               orientation="h", text="customers", title="RFM segments: revenue and customers",
               labels={"total_monetary": "Revenue (USD)", "rfm_segment": ""}),
        use_container_width=True,
    )  # fmt: skip
    right.dataframe(
        segments[["rfm_segment", "customers", "customer_share_pct", "avg_recency_days",
                  "avg_frequency", "avg_monetary"]],
        hide_index=True, use_container_width=True,
    )  # fmt: skip

    # Monthly cohorts are small, so they are rolled up to quarters for readability
    retention = load("gold/mart_cohort_retention")
    retention["cohort"] = pd.PeriodIndex(pd.to_datetime(retention.cohort_month), freq="Q").astype(
        str
    )
    sizes = retention[retention.months_since_first == 0].groupby("cohort").cohort_size.sum()
    later = retention[retention.months_since_first.between(1, 12)]
    active = later.groupby(["cohort", "months_since_first"]).active_customers.sum().unstack()
    heat = (active.div(sizes, axis=0) * 100).round(1).dropna(how="all")
    st.plotly_chart(
        px.imshow(heat, aspect="auto", color_continuous_scale="Blues", text_auto=".1f",
                  labels={"x": "Months since first order", "y": "First-order quarter",
                          "color": "Retention %"},
                  title="Cohort retention: % of customers ordering again N months later"),
        use_container_width=True,
    )  # fmt: skip

    customers = load("gold/dim_customer")
    versions = customers.groupby("Customer_ID").size()
    st.caption(
        f"dim_customer (SCD Type 2): {len(customers):,} versions for {len(versions):,} customers, "
        f"{(versions > 1).sum():,} customers changed segment at least once."
    )

# -------------------------------------------------------------------- ops
with tab_ops:
    runs = load("ops/pipeline_runs").sort_values("started_at", ascending=False)
    st.subheader("Pipeline runs")
    st.dataframe(
        runs[["started_at", "batch_id", "mode", "status", "bronze_rows", "valid_rows",
              "quarantined_rows", "silver_rows_after", "duration_seconds"]],
        hide_index=True, use_container_width=True,
    )  # fmt: skip

    dq = load("ops/dq_results")
    latest = dq[dq.run_id == runs.iloc[0].run_id] if not runs.empty else dq
    left, right = st.columns(2)
    left.subheader("Data quality checks (latest run)")
    left.dataframe(
        latest[["stage", "check_name", "failed_rows", "total_rows", "passed"]],
        hide_index=True, use_container_width=True,
    )  # fmt: skip

    quarantine = load("silver/orders_quarantine")
    right.subheader(f"Quarantined rows ({len(quarantine)})")
    if not quarantine.empty:
        quarantine["reasons"] = quarantine["_dq_failures"].apply(lambda x: ", ".join(x))
        right.dataframe(
            quarantine[["_batch_id", "Order_ID", "reasons"]],
            hide_index=True, use_container_width=True,
        )  # fmt: skip
