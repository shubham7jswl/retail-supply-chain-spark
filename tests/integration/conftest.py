import copy

import pytest

from scm.io.readers import load_sources
from scm.session import build_spark

IT_SCHEMA = "it"


def it_sources() -> dict:
    """Sources redirected away from the user's data: s3a://raw/_it/, data/_it/, Postgres schema `it`."""
    s = copy.deepcopy(load_sources())
    for cfg in s.values():
        if cfg["type"] == "jdbc":
            cfg["url"] = f"{cfg['url']}?currentSchema={IT_SCHEMA}"
        elif cfg["path"].startswith("s3a://raw/"):
            cfg["path"] = cfg["path"].replace("s3a://raw/", "s3a://raw/_it/", 1)
        else:
            cfg["path"] = cfg["path"].replace("data/", "data/_it/", 1)
    return s


@pytest.fixture(scope="session")
def s3spark(services_up):
    """Spark session with S3A configured (integration tests only)."""
    from scm.generate.publish import execute_sql
    spark = build_spark("scm-it", overrides={"spark.sql.shuffle.partitions": "8", "spark.ui.enabled": "false"})
    execute_sql(spark, load_sources()["suppliers"], f"CREATE SCHEMA IF NOT EXISTS {IT_SCHEMA}")
    return spark
