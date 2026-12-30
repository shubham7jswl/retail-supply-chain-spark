from datetime import date, datetime

from scm.io.writers import write_delta
from scm.silver.conform import build_silver_shipments, dedupe_latest

SHIP = "event_id string, po_id long, product_id int, warehouse_id int, event_type string, event_ts timestamp, qty int, dt date"


def test_dedupe_latest(spark):
    df = spark.createDataFrame([("e1", 1), ("e1", 2), ("e2", 1)], "event_id string, v int")
    assert sorted(map(tuple, dedupe_latest(df, "event_id", "v").collect())) == [("e1", 2), ("e2", 1)]


def seed_bronze_shipments(spark, tmp_path):
    lake = str(tmp_path / "lake")
    rows = [
        # landed 01-03, on time
        ("e1", 1, 1, 1, "shipped", datetime(2026, 1, 3, 9), 10, date(2026, 1, 3)),
        # landed 01-05: duplicate of e1 re-sent a minute later, plus late event e9 that happened on 01-03
        ("e1", 1, 1, 1, "shipped", datetime(2026, 1, 3, 9, 1), 10, date(2026, 1, 5)),
        ("e9", 2, 2, 1, "delivered", datetime(2026, 1, 3, 15), 4, date(2026, 1, 5)),
    ]
    write_delta(spark.createDataFrame(rows, SHIP), f"{lake}/bronze/shipments", partition_by=["dt"])
    build_silver_shipments(spark, date(2026, 1, 3), lake, 3)
    return lake


def test_late_shipment_updates_silver(spark, tmp_path):
    lake = seed_bronze_shipments(spark, tmp_path)
    build_silver_shipments(spark, date(2026, 1, 5), lake, 3)
    s = spark.read.format("delta").load(f"{lake}/silver/shipments")
    assert s.filter("event_id = 'e9' and event_date = '2026-01-03'").count() == 1
    assert s.filter("event_id = 'e1'").count() == 1
    assert s.count() == 2


def test_silver_shipments_rerun_idempotent(spark, tmp_path):
    lake = seed_bronze_shipments(spark, tmp_path)
    build_silver_shipments(spark, date(2026, 1, 5), lake, 3)
    build_silver_shipments(spark, date(2026, 1, 5), lake, 3)
    assert spark.read.format("delta").load(f"{lake}/silver/shipments").count() == 2
