import os
import shutil
import tempfile

import pytest

from scm.session import ServiceUnavailable, build_spark, preflight


@pytest.fixture(scope="session")
def spark():
    wh = tempfile.mkdtemp(prefix="scm-wh-")
    s = build_spark(
        "scm-tests",
        overrides={
            "spark.master": "local[2]",
            "spark.sql.shuffle.partitions": "4",
            "spark.sql.warehouse.dir": wh,
            "spark.driver.memory": "2g",
            "spark.ui.enabled": "false",
        },
        use_s3=False,
    )
    yield s
    s.stop()
    shutil.rmtree(wh, ignore_errors=True)


@pytest.fixture(scope="session")
def services_up():
    try:
        preflight(
            os.environ.get("S3_ENDPOINT", "http://localhost:9000"),
            os.environ.get("PG_HOST", "localhost"),
            int(os.environ.get("PG_PORT", "5432")),
        )
    except ServiceUnavailable:
        pytest.skip("MinIO/Postgres not reachable — run 'make up'")
