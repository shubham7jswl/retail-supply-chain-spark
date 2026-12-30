from datetime import date, timedelta

import pytest

from scm.config import load_profile
from scm.generate.publish import publish_day
from scm.io.readers import SourceMissing
from scm.pipeline import run_day
from tests.integration.conftest import it_sources

LAKE = "s3a://lake/_it"
ALL = ["bronze", "silver", "gold"]


def _rm(spark, path):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).delete(p, True)


@pytest.fixture(scope="module")
def seeded_tiny(s3spark):
    """Raw data for 2026-01-01..01-10 (tiny) and an empty integration lake."""
    _rm(s3spark, LAKE)
    p, sources = load_profile("tiny"), it_sources()
    for i in range(10):
        publish_day(s3spark, p, 42, date(2026, 1, 1) + timedelta(days=i), sources)
    return s3spark


@pytest.mark.integration
def test_run_day_twice_same_counts(seeded_tiny):
    spark = seeded_tiny
    a = run_day(spark, date(2026, 1, 10), ALL, lake=LAKE, sources=it_sources())
    b = run_day(spark, date(2026, 1, 10), ALL, lake=LAKE, sources=it_sources())
    assert a == b and a["gold"]["daily_demand"] > 0 and a["bronze"]["pos_sales"] == 20_000
    # review finding: JDBC bronze must pull only the day's purchase orders, not the whole table
    assert a["bronze"]["purchase_orders"] == load_profile("tiny").pos_per_day
    assert spark.read.format("delta").load(f"{LAKE}/silver/pos_sales").count() == 20_000


@pytest.mark.integration
def test_emit_day_processes_only_new_partition(seeded_tiny):
    spark = seeded_tiny
    publish_day(spark, load_profile("tiny"), 42, date(2026, 1, 11), it_sources())
    run_day(spark, date(2026, 1, 11), ALL, lake=LAKE, sources=it_sources())
    dts = spark.read.format("delta").load(f"{LAKE}/gold/daily_demand").select("dt").distinct().count()
    assert dts == 2   # 01-10 and 01-11 only
    for t in ("inventory_cover", "supplier_performance", "stockout_events", "reorder_recommendations"):
        spark.read.format("delta").load(f"{LAKE}/gold/{t}")  # every gold table exists


@pytest.mark.integration
def test_silver_gold_layers_on_unprocessed_date_raise(seeded_tiny):
    with pytest.raises(SourceMissing):
        run_day(seeded_tiny, date(2030, 1, 1), ["silver", "gold"], lake=LAKE, sources=it_sources())


@pytest.mark.integration
def test_run_missing_date_raises_before_writing(seeded_tiny):
    spark = seeded_tiny
    with pytest.raises(SourceMissing, match="2030-01-01"):
        run_day(spark, date(2030, 1, 1), ALL, lake=LAKE, sources=it_sources())
    bronze = spark.read.format("delta").load(f"{LAKE}/bronze/suppliers")
    assert bronze.filter("dt = '2030-01-01'").count() == 0
