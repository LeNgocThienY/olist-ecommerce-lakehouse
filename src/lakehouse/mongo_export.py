"""Publish Gold marts to MongoDB for application / API consumers."""

from __future__ import annotations

import logging
import math
from datetime import date, datetime

from pyspark.sql import SparkSession

from lakehouse import delta_io
from lakehouse.config import Settings

log = logging.getLogger(__name__)

# Collection name -> (Gold table, fields used as the document key)
COLLECTIONS = {
    "overview": ("mart_overview", []),
    "monthly_sales": ("mart_monthly_sales", ["order_month"]),
    "state_monthly": ("mart_state_monthly", ["order_month", "state"]),
    "category_monthly": ("mart_category_monthly", ["order_month", "category"]),
    "seller_performance": ("mart_seller_performance", ["seller_id"]),
    "delivery_vs_review": ("mart_delivery_vs_review", ["delivery_bucket"]),
    "rfm_customers": ("mart_rfm_customers", ["customer_unique_id"]),
    "rfm_segments": ("mart_rfm_segments", ["rfm_segment"]),
    "cohort_retention": ("mart_cohort_retention", ["cohort_month", "months_since_first"]),
}


def _clean(value):
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, date) and not isinstance(value, datetime):
        return datetime(value.year, value.month, value.day)
    return value


def to_documents(rows: list[dict], keys: list[str]) -> list[dict]:
    docs = []
    for row in rows:
        doc = {k: _clean(v) for k, v in row.items()}
        if keys:
            doc["_id"] = "|".join(str(doc[k]) for k in keys)
        docs.append(doc)
    return docs


def export(spark: SparkSession, settings: Settings, client=None) -> dict[str, int]:
    """Replace each collection with the current Gold mart (idempotent)."""
    if client is None:
        from pymongo import MongoClient

        client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=5000)
    db = client[settings.mongo_database]

    written = {}
    for collection, (table, keys) in COLLECTIONS.items():
        rows = [r.asDict() for r in delta_io.read(spark, settings.path(table)).collect()]
        docs = to_documents(rows, keys)
        db[collection].delete_many({})
        if docs:
            db[collection].insert_many(docs)
        for key in keys:
            db[collection].create_index(key)
        written[collection] = len(docs)
        log.info("MongoDB %s.%s: %d documents", settings.mongo_database, collection, len(docs))
    return written
