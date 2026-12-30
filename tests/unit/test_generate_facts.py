from datetime import date

from pyspark.sql import functions as F

from scm.config import load_profile
from scm.generate.facts import gen_inventory, gen_pos_sales, gen_purchase_orders, gen_shipments, po_window


def test_sku_skew_top1pct_share(spark):
    df = gen_pos_sales(spark, load_profile("tiny"), 42, date(2026, 1, 5), False)
    top = df.groupBy("product_id").count().orderBy(F.desc("count")).limit(5)  # 1% of 500
    assert top.agg(F.sum("count")).first()[0] / df.count() >= 0.25


def test_mega_store_share(spark):
    df = gen_pos_sales(spark, load_profile("tiny"), 42, date(2026, 1, 5), False)
    assert 0.27 <= df.filter("store_id <= 3").count() / df.count() <= 0.33


def test_holiday_triples_rows(spark):
    p = load_profile("tiny")
    assert gen_pos_sales(spark, p, 42, date(2026, 1, 1), True).count() == 3 * p.sales_per_day


def test_txn_ids_unique_across_days(spark):
    p = load_profile("tiny")
    a = gen_pos_sales(spark, p, 42, date(2026, 1, 5), False)
    b = gen_pos_sales(spark, p, 42, date(2026, 1, 6), False)
    u = a.union(b)
    assert u.select("txn_id").distinct().count() == u.count()


def test_purchase_orders_promised_after_order(spark):
    po, lines = gen_purchase_orders(spark, load_profile("tiny"), 42, date(2026, 1, 2))
    assert po.count() == 200 and po.filter("promised_date < order_date + 2").count() == 0
    assert 200 <= lines.count() <= 1000 and lines.select("po_line_id").distinct().count() == lines.count()


def test_shipments_late_and_duplicates(spark):
    p = load_profile("tiny")
    dt = date(2026, 1, 14)
    po, lines = po_window(spark, p, 42, dt)
    s = gen_shipments(spark, p, 42, dt, po, lines)
    lag = s.select(F.datediff(F.lit(dt.isoformat()), F.to_date("event_ts")).alias("lag"))
    assert lag.agg(F.max("lag")).first()[0] <= 3 and lag.filter("lag >= 1").count() > 0
    assert lag.filter("lag < 0").count() == 0
    assert s.count() > s.select("event_id").distinct().count()


def test_delivered_never_exceeds_ordered(spark):
    p = load_profile("tiny")
    dt = date(2026, 1, 14)
    po, lines = po_window(spark, p, 42, dt)
    s = gen_shipments(spark, p, 42, dt, po, lines).filter("event_type = 'delivered'")
    j = s.join(lines, ["po_id", "product_id"])
    assert j.count() > 0 and j.filter("qty > ordered_qty").count() == 0


def test_inventory_grain(spark):
    p = load_profile("tiny")
    inv = gen_inventory(spark, p, 42, date(2026, 1, 5))
    assert inv.count() == p.n_warehouses * p.n_products
    assert inv.filter("on_hand = 0").count() > 0 and inv.filter("on_hand < 0").count() == 0
