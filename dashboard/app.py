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

# A local pipeline run wins; otherwise fall back to the committed snapshot (online demo)
SNAPSHOT = Path(__file__).parent / "snapshot"
_local = Path(os.getenv("LAKEHOUSE_BASE_PATH", "lakehouse"))
BASE = _local if (_local / "gold" / "mart_overview").exists() else SNAPSHOT
BLUE = "#1f6feb"

st.set_page_config(page_title="Olist Lakehouse", layout="wide")


@st.cache_data(ttl=60)
def load(relative: str) -> pd.DataFrame:
    path = BASE / relative
    if not (path / "_delta_log").exists():
        return pd.DataFrame()
    return DeltaTable(str(path)).to_pyarrow_table().to_pandas()


def brl(value: float) -> str:
    return f"R$ {value / 1e6:,.2f}M" if abs(value) >= 1e6 else f"R$ {value:,.0f}"


def chart(fig, **layout):
    fig.update_layout(margin=dict(t=50, l=10, r=10, b=10), **layout)
    st.plotly_chart(fig, use_container_width=True)


overview = load("gold/mart_overview")
if overview.empty:
    st.error(f"No Gold tables under '{BASE}'. Run the pipeline first (see README).")
    st.stop()

o = overview.iloc[0]
st.title("Olist E-commerce Lakehouse")
st.caption(
    f"Brazilian marketplace orders, {o.first_month:%b %Y} to {o.last_month:%b %Y} · "
    + (
        "snapshot of the Gold tables after loading all 11 monthly extracts"
        if BASE == SNAPSHOT
        else f"Delta tables in `{BASE}`"
    )
)

tab_sales, tab_delivery, tab_customers, tab_ops = st.tabs(
    ["Sales", "Delivery & reviews", "Customers", "Pipeline & data quality"]
)
monthly = load("gold/mart_monthly_sales").sort_values("order_month")
# The first and last months of the dataset hold a handful of orders only
monthly = monthly[monthly.orders >= 100]

# ------------------------------------------------------------------ sales
with tab_sales:
    k = st.columns(5)
    k[0].metric("Revenue (items)", brl(o.revenue))
    k[1].metric("Orders", f"{o.orders:,}")
    k[2].metric("Customers", f"{o.customers:,}")
    k[3].metric("Avg order value", brl(o.avg_order_value))
    k[4].metric("Avg review", f"{o.avg_review:.2f} / 5")

    chart(
        px.bar(monthly, x="order_month", y="revenue", title="Monthly revenue (BRL)",
               labels={"order_month": "", "revenue": ""}, color_discrete_sequence=[BLUE]),
    )  # fmt: skip

    left, right = st.columns([3, 2])
    states = (
        load("gold/mart_state_monthly").groupby("state", as_index=False).revenue.sum()
        .nlargest(10, "revenue").sort_values("revenue")
    )  # fmt: skip
    with left:
        chart(px.bar(states, x="revenue", y="state", orientation="h",
                     title="Top 10 customer states by revenue",
                     labels={"revenue": "BRL", "state": ""},
                     color_discrete_sequence=[BLUE]))  # fmt: skip
    categories = (
        load("gold/mart_category_monthly").groupby("category", as_index=False)
        .agg(revenue=("revenue", "sum"), items=("items_sold", "sum"))
        .nlargest(10, "revenue").sort_values("revenue")
    )  # fmt: skip
    with right:
        chart(px.bar(categories, x="revenue", y="category", orientation="h",
                     title="Top 10 categories by revenue",
                     labels={"revenue": "BRL", "category": ""},
                     color_discrete_sequence=[BLUE]))  # fmt: skip

# --------------------------------------------------------- delivery/reviews
with tab_delivery:
    buckets = load("gold/mart_delivery_vs_review").sort_values("delivery_bucket")
    buckets["bucket"] = buckets.delivery_bucket.str[3:]
    left, right = st.columns([3, 2])
    with left:
        chart(px.bar(buckets, x="bucket", y="avg_review", text="avg_review",
                     title="Average review score by delivery vs promised date",
                     labels={"bucket": "", "avg_review": "Avg review (1-5)"},
                     color_discrete_sequence=[BLUE]), yaxis_range=[0, 5])  # fmt: skip
    with right:
        chart(px.bar(buckets, x="bucket", y="low_review_pct", text="low_review_pct",
                     title="Share of 1-2 star reviews (%)",
                     labels={"bucket": "", "low_review_pct": "%"},
                     color_discrete_sequence=["#d1242f"]))  # fmt: skip

    chart(px.line(monthly, x="order_month", y=["late_pct", "avg_delivery_days"], markers=True,
                  title="Late deliveries (%) and average delivery time (days) by month",
                  labels={"order_month": "", "value": "", "variable": ""}))  # fmt: skip

    by_state = load("gold/mart_state_monthly")
    by_state = by_state.assign(late=by_state.late_pct.fillna(0) * by_state.orders / 100)
    by_state = by_state.groupby("state", as_index=False).agg(orders=("orders", "sum"),
                                                             late=("late", "sum"))  # fmt: skip
    by_state["late_pct"] = (by_state.late / by_state.orders * 100).round(1)
    by_state = by_state[by_state.orders >= 300].sort_values("late_pct")
    chart(px.bar(by_state, x="state", y="late_pct", title="Late delivery rate by customer state (%)",
                 labels={"state": "", "late_pct": "%"},
                 color_discrete_sequence=[BLUE]))  # fmt: skip

# -------------------------------------------------------------- customers
with tab_customers:
    segments = load("gold/mart_rfm_segments").sort_values("total_monetary")
    left, right = st.columns([3, 2])
    with left:
        chart(px.bar(segments, x="total_monetary", y="rfm_segment", orientation="h",
                     text="customers", title="RFM segments: revenue (bar) and customers (label)",
                     labels={"total_monetary": "BRL", "rfm_segment": ""},
                     color_discrete_sequence=[BLUE]))  # fmt: skip
    right.dataframe(
        segments.sort_values("total_monetary", ascending=False)[
            ["rfm_segment", "customers", "customer_share_pct", "avg_recency_days",
             "avg_frequency", "avg_monetary"]],
        hide_index=True, use_container_width=True,
    )  # fmt: skip

    retention = load("gold/mart_cohort_retention")
    retention["cohort"] = pd.PeriodIndex(pd.to_datetime(retention.cohort_month), freq="Q").astype(
        str
    )
    sizes = retention[retention.months_since_first == 0].groupby("cohort").cohort_size.sum()
    later = retention[retention.months_since_first.between(1, 12)]
    active = later.groupby(["cohort", "months_since_first"]).active_customers.sum().unstack()
    heat = (active.div(sizes, axis=0) * 100).round(2).dropna(how="all")
    heat = heat[sizes.reindex(heat.index) >= 100]
    chart(px.imshow(heat, aspect="auto", color_continuous_scale="Blues", text_auto=".2f",
                    labels={"x": "Months since first order", "y": "First-order quarter",
                            "color": "%"},
                    title="Repeat purchase: % of each cohort ordering again N months later"))  # fmt: skip

    customers = load("gold/dim_customer")
    versions = customers.groupby("customer_unique_id").size()
    st.caption(
        f"dim_customer (SCD Type 2): {len(customers):,} address versions for "
        f"{len(versions):,} customers; {(versions > 1).sum():,} customers ordered from "
        "more than one address."
    )

# -------------------------------------------------------------------- ops
with tab_ops:
    runs = load("ops/pipeline_runs").sort_values("started_at", ascending=False)
    st.subheader("Pipeline runs")
    st.dataframe(
        runs[["batch_id", "mode", "status", "rows_landed", "rows_quarantined",
              "orders_affected", "months_affected", "bronze_seconds", "silver_seconds",
              "gold_seconds", "checks_seconds", "duration_seconds"]],
        hide_index=True, use_container_width=True,
    )  # fmt: skip

    dq = load("ops/dq_results")
    # Silver rules check each batch's rows, so they add up; Gold checks scan whole tables,
    # so only the latest run counts
    latest = dq[dq.stage == "gold"].checked_at.max()
    dq = dq[(dq.stage == "silver") | (dq.checked_at == latest)]
    issues = (
        dq[dq.failed_rows > 0].groupby(["stage", "entity", "check_name", "severity"],
                                       as_index=False).failed_rows.sum()
        .sort_values("failed_rows", ascending=False)
    )  # fmt: skip
    left, right = st.columns([3, 2])
    left.subheader("Data quality findings")
    left.caption("Silver: rows failing a rule, all batches. Gold: latest run.")
    left.dataframe(issues, hide_index=True, use_container_width=True)

    quarantine = load("silver/_quarantine")
    right.subheader(f"Quarantined rows ({len(quarantine)})")
    if not quarantine.empty:
        quarantine["rules"] = quarantine.failed_rules.apply(", ".join)
        right.dataframe(quarantine[["_batch_id", "entity", "record_key", "rules"]],
                        hide_index=True, use_container_width=True)  # fmt: skip
