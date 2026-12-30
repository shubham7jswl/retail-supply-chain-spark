from datetime import date

import pytest

from scm.io.readers import SourceMissing
from scm.io.writers import write_delta
from scm.silver.conform import build_silver


def test_build_silver_on_empty_lake_raises(spark, tmp_path):
    with pytest.raises(SourceMissing, match="bronze"):
        build_silver(spark, date(2026, 1, 2), str(tmp_path / "lake"), 3)


def test_build_silver_on_unprocessed_date_raises_and_keeps_silver(spark, tmp_path):
    lake = str(tmp_path / "lake")
    write_delta(spark.createDataFrame([(date(2026, 1, 1), 1)], "dt date, txn_id long"), f"{lake}/bronze/pos_sales",
                partition_by=["dt"])
    write_delta(spark.createDataFrame([(1, "north")], "warehouse_id int, region string"), f"{lake}/silver/warehouses")
    with pytest.raises(SourceMissing, match="pos_sales.*2026-01-02"):
        build_silver(spark, date(2026, 1, 2), lake, 3)
    assert spark.read.format("delta").load(f"{lake}/silver/warehouses").count() == 1
