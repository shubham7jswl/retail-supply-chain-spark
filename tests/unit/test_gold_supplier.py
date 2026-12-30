from datetime import date, datetime

import pytest

from scm.gold.supplier import supplier_performance

PO = "po_id long, supplier_id int, warehouse_id int, order_date date, promised_date date"
LINE = "po_line_id long, po_id long, product_id int, ordered_qty int"
SHIP = "event_id string, po_id long, product_id int, warehouse_id int, event_type string, event_ts timestamp, qty int, event_date date"


def supplier_fixture(spark, short=False):
    pos = spark.createDataFrame([(1, 7, 1, date(2026, 1, 1), date(2026, 1, 5)),
                                 (2, 7, 1, date(2026, 1, 1), date(2026, 1, 5))], PO)
    lines = spark.createDataFrame([(11, 1, 100, 10), (21, 2, 100, 10)], LINE)
    ships = spark.createDataFrame([
        ("11-delivered", 1, 100, 1, "delivered", datetime(2026, 1, 4, 9), 6 if short else 10, date(2026, 1, 4)),
        ("21-delivered", 2, 100, 1, "delivered", datetime(2026, 1, 6, 9), 10, date(2026, 1, 6)),
        ("21-shipped", 2, 100, 1, "shipped", datetime(2026, 1, 5, 9), 10, date(2026, 1, 5)),
    ], SHIP)
    products = spark.createDataFrame([(100, "toys")], "product_id int, category string")
    return pos, lines, ships, products


def test_otif_and_lead_time(spark):
    # PO1 ordered 01-01 promised 01-05: delivered 01-04 full -> OTIF; PO2 delivered 01-06 -> late
    r = supplier_performance(*supplier_fixture(spark), as_of=date(2026, 1, 10)).first()
    assert r.otif_pct == pytest.approx(50.0) and r.lead_time_p50 in (3, 5) and r.rank_in_category == 1
    assert r.lead_time_p90 == 5 and r.supplier_id == 7 and r.category == "toys"


def test_short_delivery_is_not_in_full(spark):
    r = supplier_performance(*supplier_fixture(spark, short=True), as_of=date(2026, 1, 10)).first()
    assert r.otif_pct == pytest.approx(0.0)


def test_orders_outside_window_ignored(spark):
    assert supplier_performance(*supplier_fixture(spark), as_of=date(2026, 3, 1)).count() == 0


def test_rank_within_category(spark):
    pos, lines, ships, products = supplier_fixture(spark)
    pos2 = pos.union(spark.createDataFrame([(3, 8, 1, date(2026, 1, 1), date(2026, 1, 5))], PO))
    lines2 = lines.union(spark.createDataFrame([(31, 3, 100, 10)], LINE))
    ships2 = ships.union(spark.createDataFrame(
        [("31-delivered", 3, 100, 1, "delivered", datetime(2026, 1, 3, 9), 10, date(2026, 1, 3))], SHIP))
    ranks = {r.supplier_id: r.rank_in_category
             for r in supplier_performance(pos2, lines2, ships2, products, as_of=date(2026, 1, 10)).collect()}
    assert ranks == {8: 1, 7: 2}
