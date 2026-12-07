import pytest

from lakehouse.config import Settings
from lakehouse.spark import build_spark


@pytest.fixture(scope="session")
def spark():
    # Tiny test tables: per-query planning, not data, dominates, so trim the fixed overheads
    tuning = {
        "spark.databricks.delta.snapshotPartitions": "1",
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.codegen.wholeStage": "false",
        "spark.ui.enabled": "false",
    }
    settings = Settings(
        spark_master="local[2]", shuffle_partitions=2, driver_memory="2g", spark_extra_conf=tuning
    )
    session = build_spark(settings)
    yield session
    session.stop()


@pytest.fixture()
def settings(tmp_path):
    return Settings(base_path=str(tmp_path / "lakehouse"), shuffle_partitions=2)
