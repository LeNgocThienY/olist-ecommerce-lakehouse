import pytest

from lakehouse.config import Settings
from lakehouse.spark import build_spark


@pytest.fixture(scope="session")
def spark():
    settings = Settings(spark_master="local[2]", shuffle_partitions=2, driver_memory="1g")
    session = build_spark(settings)
    yield session
    session.stop()


@pytest.fixture()
def settings(tmp_path):
    return Settings(base_path=str(tmp_path / "lakehouse"), shuffle_partitions=2)
