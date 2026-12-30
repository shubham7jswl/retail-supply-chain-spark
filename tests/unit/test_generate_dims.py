from datetime import date

from scm.config import load_profile
from scm.generate.dims import gen_calendar, gen_products, gen_stores, gen_suppliers, gen_warehouses
from scm.schemas import SCHEMAS


def test_profile_values():
    p = load_profile("tiny")
    assert (p.n_products, p.n_stores, p.n_suppliers, p.n_warehouses, p.sales_per_day, p.pos_per_day, p.days) == \
        (500, 20, 30, 3, 20_000, 200, 14)


def test_deterministic(spark):
    p = load_profile("tiny")
    a = gen_products(spark, p, 42, date(2026, 1, 5)).collect()
    assert a == gen_products(spark, p, 42, date(2026, 1, 5)).collect() and len(a) == 500


def _shape(schema):
    return [(f.name, f.dataType) for f in schema]


def test_matches_schema(spark):
    p = load_profile("tiny")
    assert _shape(gen_products(spark, p, 42, date(2026, 1, 5)).schema) == _shape(SCHEMAS["products"])
    assert _shape(gen_suppliers(spark, p, 42, date(2026, 1, 5)).schema) == _shape(SCHEMAS["suppliers"])
    assert _shape(gen_stores(spark, p, 42).schema) == _shape(SCHEMAS["stores"])
    assert _shape(gen_warehouses(spark, p).schema) == _shape(SCHEMAS["warehouses"])


def test_supplier_changes_about_two_percent(spark):
    p = load_profile("medium")  # 400 suppliers
    d1 = gen_suppliers(spark, p, 42, date(2026, 1, 5))
    d2 = gen_suppliers(spark, p, 42, date(2026, 1, 6))
    changed = (d1.alias("a").join(d2.alias("b"), "supplier_id")
               .filter("a.lead_time_days != b.lead_time_days").count())
    assert 1 <= changed <= 20


def test_unchanged_supplier_keeps_value_across_days(spark):
    p = load_profile("tiny")
    d1 = {r.supplier_id: r.lead_time_days for r in gen_suppliers(spark, p, 42, date(2026, 1, 5)).collect()}
    d2 = {r.supplier_id: (r.lead_time_days, r.updated_at.date())
          for r in gen_suppliers(spark, p, 42, date(2026, 1, 6)).collect()}
    for sid, (lt, upd) in d2.items():
        if upd != date(2026, 1, 6):
            assert d1[sid] == lt
    assert all(2 <= lt <= 21 for lt, _ in d2.values())


def test_mega_stores_and_warehouse_mapping(spark):
    s = gen_stores(spark, load_profile("tiny"), 42)
    assert [r.store_id for r in s.filter("is_mega").orderBy("store_id").collect()] == [1, 2, 3]
    assert s.filter("store_id = 4").first().warehouse_id == 1


def test_calendar_holidays(spark):
    c = gen_calendar(spark, date(2026, 1, 1), 3)
    assert [r.is_holiday for r in c.orderBy("date").collect()] == [True, False, False]
