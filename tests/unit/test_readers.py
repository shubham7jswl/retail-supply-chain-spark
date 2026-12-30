from datetime import date

import pytest

from scm.io.readers import SourceMissing, jdbc_options, read_source


def test_jdbc_options_partitioned():
    o = jdbc_options({"url": "jdbc:postgresql://h/scm", "table": "po_lines", "user": "u", "password": "p",
                      "partition_column": "po_line_id", "lower_bound": 1, "upper_bound": 1000,
                      "num_partitions": 8, "fetchsize": 10000})
    assert o["partitionColumn"] == "po_line_id" and o["numPartitions"] == "8" and o["fetchsize"] == "10000"
    assert o["lowerBound"] == "1" and o["upperBound"] == "1000"
    assert o["dbtable"] == "po_lines"


def test_jdbc_options_query_without_partitioning():
    o = jdbc_options({"url": "jdbc:postgresql://h/scm", "query": "select 1", "user": "u", "password": "p"})
    assert o["query"] == "select 1" and "dbtable" not in o and "partitionColumn" not in o


def test_local_csv_explicit_schema_and_corrupt(spark, tmp_path):
    d = tmp_path / "inv" / "dt=2026-01-01"
    d.mkdir(parents=True)
    (d / "a.csv").write_text("snapshot_date,warehouse_id,product_id,on_hand,on_order\n"
                             "2026-01-01,1,1,5,0\n2026-01-01,x,1,5,0\n")
    src = {"inventory_snapshots": {"type": "local", "format": "csv", "path": str(tmp_path / "inv"),
                                   "schema": "inventory_snapshots"}}
    # Spark refuses queries that touch only _corrupt_record on a raw scan; cache first (Spark docs).
    df = read_source(spark, "inventory_snapshots", date(2026, 1, 1), src).cache()
    assert df.count() == 2 and df.filter("_corrupt_record is not null").count() == 1
    assert "dt" in df.columns


def test_missing_partition_raises(spark, tmp_path):
    src = {"pos_sales": {"type": "local", "format": "parquet", "path": str(tmp_path), "schema": "pos_sales"}}
    with pytest.raises(SourceMissing, match="pos_sales.*2026-01-09"):
        read_source(spark, "pos_sales", date(2026, 1, 9), src)
