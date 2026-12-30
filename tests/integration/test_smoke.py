import pytest

from scm.config import load_yaml
from scm.session import build_spark


def read_jdbc_query(spark, query):
    cfg = load_yaml("conf/sources.yaml")["_jdbc"]
    return (spark.read.format("jdbc").option("url", cfg["url"]).option("user", cfg["user"])
            .option("password", cfg["password"]).option("driver", cfg["driver"]).option("query", query).load())


@pytest.mark.integration
def test_s3_delta_and_jdbc(services_up):
    s = build_spark("smoke")
    s.range(5).write.format("delta").mode("overwrite").save("s3a://lake/_smoke")
    assert s.read.format("delta").load("s3a://lake/_smoke").count() == 5
    assert read_jdbc_query(s, "select 1 as x").collect()[0].x == 1
