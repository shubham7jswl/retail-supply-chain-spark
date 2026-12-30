from datetime import date

import pytest

from scm.gold.demand import daily_demand


def sales_df(spark, rows, store_id=1, product_id=1):
    return spark.createDataFrame([(date.fromisoformat(d), store_id, product_id, q) for d, q in rows],
                                 "dt date, store_id int, product_id int, qty int")


def stores_df(spark):
    return spark.createDataFrame([(1, 1), (2, 1)], "store_id int, warehouse_id int")


def test_rolling_avg_uses_calendar_days_not_rows(spark):
    # sales only on 01-01 (7 units) and 01-07 (7 units); 5 empty days between
    d = daily_demand(sales_df(spark, [("2026-01-01", 7), ("2026-01-07", 7)]), stores_df(spark))
    assert d.filter("dt = '2026-01-07'").first().avg_7d == pytest.approx(2.0)


def test_days_without_sales_are_present_with_zero_units(spark):
    d = daily_demand(sales_df(spark, [("2026-01-01", 7), ("2026-01-07", 7)]), stores_df(spark))
    r = d.filter("dt = '2026-01-04'").first()
    assert r.units == 0 and r.avg_7d == pytest.approx(7 / 4)  # data starts 01-01: 4 days available


def test_demand_aggregates_stores_to_warehouse(spark):
    s = sales_df(spark, [("2026-01-01", 3)], store_id=1).union(sales_df(spark, [("2026-01-01", 4)], store_id=2))
    assert daily_demand(s, stores_df(spark)).first().units == 7


def test_wow_change(spark):
    d = daily_demand(sales_df(spark, [("2026-01-01", 10), ("2026-01-08", 15)]), stores_df(spark))
    assert d.filter("dt = '2026-01-08'").first().wow_change == pytest.approx(0.5)
    assert d.filter("dt = '2026-01-07'").first().wow_change is None  # zero last week -> no ratio


def test_std_28d_sample_over_calendar_days(spark):
    # 28 days with units [28, 0, 0, ...]: mean 1, sample std = sqrt((27*1 + 27^2... ) computed below
    d = daily_demand(sales_df(spark, [("2026-01-01", 28), ("2026-01-28", 0)]), stores_df(spark))
    r = d.filter("dt = '2026-01-28'").first()
    expected = ((28 - 1) ** 2 + 27 * (0 - 1) ** 2) / 27
    assert r.avg_28d == pytest.approx(1.0) and r.std_28d == pytest.approx(expected ** 0.5)


def test_avg_28d_during_warmup_uses_days_available(spark):
    # 14 days of history at 10 units/day: the 28-day average is 10, not 140/28 = 5
    rows = [(f"2026-01-{d:02d}", 10) for d in range(1, 15)]
    r = daily_demand(sales_df(spark, rows), stores_df(spark)).filter("dt = '2026-01-14'").first()
    assert r.avg_28d == pytest.approx(10.0) and r.avg_7d == pytest.approx(10.0) and r.std_28d == pytest.approx(0.0)


def test_first_day_has_zero_std_not_error(spark):
    r = daily_demand(sales_df(spark, [("2026-01-01", 5)]), stores_df(spark)).first()
    assert r.avg_28d == pytest.approx(5.0) and r.std_28d == pytest.approx(0.0)
