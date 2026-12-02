"""Pipeline settings loaded from YAML, with environment variable overrides."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

DEFAULT_CONFIG = Path(__file__).resolve().parents[2] / "config" / "local.yaml"

# Table locations relative to storage.base_path
TABLES = {
    "bronze_orders": "bronze/orders",
    "silver_orders": "silver/orders",
    "silver_quarantine": "silver/orders_quarantine",
    "dim_customer": "gold/dim_customer",
    "dim_product": "gold/dim_product",
    "dim_location": "gold/dim_location",
    "dim_payment": "gold/dim_payment",
    "dim_shipping": "gold/dim_shipping",
    "dim_order_status": "gold/dim_order_status",
    "dim_date": "gold/dim_date",
    "fact_sales": "gold/fact_sales",
    "pipeline_runs": "ops/pipeline_runs",
    "dq_results": "ops/dq_results",
}


@dataclass
class Settings:
    app_name: str = "global-ecommerce-lakehouse"
    spark_master: str = "local[*]"
    shuffle_partitions: int = 8
    driver_memory: str = "2g"
    spark_extra_conf: dict = field(default_factory=dict)
    base_path: str = "./lakehouse"
    register_tables: bool = False
    database: str = "ecommerce_gold"
    fail_on_error: bool = True
    revenue_tolerance: float = 0.05
    allowed_order_status: list = field(
        default_factory=lambda: ["Delivered", "Returned", "Processing", "Cancelled"]
    )
    mongo_enabled: bool = False
    mongo_uri: str = "mongodb://localhost:27017/"
    mongo_database: str = "GlobalEcommerceDB"

    def path(self, table: str) -> str:
        """Full storage path of a known table (or a gold mart name such as 'mart_rfm')."""
        relative = TABLES.get(table, f"gold/{table}")
        base = self.base_path.rstrip("/")
        if "://" not in base:
            base = str(Path(base).resolve())
        return f"{base}/{relative}"


def _env_bool(value: str) -> bool:
    return value.strip().lower() in {"1", "true", "yes", "on"}


def load_settings(path: str | os.PathLike | None = None) -> Settings:
    config_path = Path(path) if path else DEFAULT_CONFIG
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}

    spark = raw.get("spark", {})
    storage = raw.get("storage", {})
    catalog = raw.get("catalog", {})
    quality = raw.get("quality", {})
    mongo = raw.get("mongo", {})

    settings = Settings(
        app_name=raw.get("app_name", Settings.app_name),
        spark_master=spark.get("master", Settings.spark_master),
        shuffle_partitions=int(spark.get("shuffle_partitions", Settings.shuffle_partitions)),
        driver_memory=spark.get("driver_memory", Settings.driver_memory),
        spark_extra_conf=spark.get("extra_conf", {}) or {},
        base_path=storage.get("base_path", Settings.base_path),
        register_tables=bool(catalog.get("register_tables", False)),
        database=catalog.get("database", Settings.database),
        fail_on_error=bool(quality.get("fail_on_error", True)),
        revenue_tolerance=float(quality.get("revenue_tolerance", 0.05)),
        allowed_order_status=quality.get(
            "allowed_order_status", ["Delivered", "Returned", "Processing", "Cancelled"]
        ),
        mongo_enabled=bool(mongo.get("enabled", False)),
        mongo_uri=mongo.get("uri", Settings.mongo_uri),
        mongo_database=mongo.get("database", Settings.mongo_database),
    )

    # Environment overrides (used by Docker Compose and CI)
    if os.getenv("LAKEHOUSE_BASE_PATH"):
        settings.base_path = os.environ["LAKEHOUSE_BASE_PATH"]
    if os.getenv("SPARK_MASTER"):
        settings.spark_master = os.environ["SPARK_MASTER"]
    if os.getenv("MONGO_URI"):
        settings.mongo_uri = os.environ["MONGO_URI"]
    if os.getenv("MONGO_ENABLED"):
        settings.mongo_enabled = _env_bool(os.environ["MONGO_ENABLED"])

    return settings
