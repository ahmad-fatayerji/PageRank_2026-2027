import pytest

from src.config import get_spark

TEST_PARTITIONS = 4


@pytest.fixture(scope="session")
def spark():
    """Local Spark session (local[2]) with the mandatory AGENTS.md settings."""
    session = get_spark("pagerank-tests", TEST_PARTITIONS, master="local[2]",
                        extra_conf={"spark.ui.enabled": "false",
                                    "spark.eventLog.enabled": "false"})
    yield session
    session.stop()
