"""Pipeline settings loaded from YAML, with environment variable overrides."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

DEFAULT_CONFIG = Path(__file__).resolve().parents[2] / "config" / "local.yaml"

ENTITIES = [
    "orders",
    "order_items",
    "customers",
    "payments",
    "reviews",
    "products",
    "sellers",
    "category_translation",
]

# Table locations relative to storage.base_path. Any other name resolves to gold/<name>.
TABLES = {
    **{f"bronze_{e}": f"bronze/{e}" for e in ENTITIES},
    **{f"silver_{e}": f"silver/{e}" for e in ENTITIES},
    "quarantine": "silver/_quarantine",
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
    # incremental: only orders and months touched by a batch are recomputed in Gold
    # full: every Gold table is rebuilt from Silver on each run (used as a benchmark baseline)
    gold_mode: str = "incremental"
    fail_on_error: bool = True
    payment_tolerance: float = 1.0
    mongo_enabled: bool = False
    mongo_uri: str = "mongodb://localhost:27017/"
    mongo_database: str = "ecommerce"

    def path(self, table: str) -> str:
        """Full storage path of a known table, or of a Gold table such as 'mart_rfm_segments'."""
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
    gold = raw.get("gold", {})
    quality = raw.get("quality", {})
    mongo = raw.get("mongo", {})
    defaults = Settings()

    settings = Settings(
        app_name=raw.get("app_name", defaults.app_name),
        spark_master=spark.get("master", defaults.spark_master),
        shuffle_partitions=int(spark.get("shuffle_partitions", defaults.shuffle_partitions)),
        driver_memory=spark.get("driver_memory", defaults.driver_memory),
        spark_extra_conf=spark.get("extra_conf", {}) or {},
        base_path=storage.get("base_path", defaults.base_path),
        register_tables=bool(catalog.get("register_tables", False)),
        database=catalog.get("database", defaults.database),
        gold_mode=gold.get("mode", defaults.gold_mode),
        fail_on_error=bool(quality.get("fail_on_error", True)),
        payment_tolerance=float(quality.get("payment_tolerance", defaults.payment_tolerance)),
        mongo_enabled=bool(mongo.get("enabled", False)),
        mongo_uri=mongo.get("uri", defaults.mongo_uri),
        mongo_database=mongo.get("database", defaults.mongo_database),
    )

    # Environment overrides (Docker Compose, Airflow, CI)
    overrides = {
        "LAKEHOUSE_BASE_PATH": "base_path",
        "SPARK_MASTER": "spark_master",
        "MONGO_URI": "mongo_uri",
        "GOLD_MODE": "gold_mode",
    }
    for env, attr in overrides.items():
        if os.getenv(env):
            setattr(settings, attr, os.environ[env])
    if os.getenv("MONGO_ENABLED"):
        settings.mongo_enabled = _env_bool(os.environ["MONGO_ENABLED"])
    if settings.gold_mode not in {"incremental", "full"}:
        raise ValueError(f"gold.mode must be 'incremental' or 'full', got {settings.gold_mode!r}")
    return settings
