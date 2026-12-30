import pytest

from scm.session import build_spark


@pytest.fixture(scope="session")
def s3spark(services_up):
    """Spark session with S3A configured (integration tests only)."""
    return build_spark("scm-it", overrides={"spark.sql.shuffle.partitions": "8", "spark.ui.enabled": "false"})
