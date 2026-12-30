from datetime import date, timedelta

from scm.gold.inventory import inventory_cover, stockout_events

D0 = date(2026, 1, 1)


def inv_df(spark, on_hand, dt=D0):
    return spark.createDataFrame([(dt, 1, 1, on_hand, 0)], "dt date, warehouse_id int, product_id int, on_hand int, on_order int")


def demand_df(spark, avg_28d, dt=D0):
    return spark.createDataFrame([(dt, 1, 1, avg_28d)], "dt date, warehouse_id int, product_id int, avg_28d double")


def inv_series(spark, on_hands):
    return spark.createDataFrame([(D0 + timedelta(days=i), 1, 1, v, 0) for i, v in enumerate(on_hands)],
                                 "dt date, warehouse_id int, product_id int, on_hand int, on_order int")


def demand_const(spark, avg, n=5):
    return spark.createDataFrame([(D0 + timedelta(days=i), 1, 1, avg) for i in range(n)],
                                 "dt date, warehouse_id int, product_id int, avg_28d double")


def test_days_of_cover_zero_demand_is_null(spark):
    c = inventory_cover(inv_df(spark, on_hand=10), demand_df(spark, avg_28d=0.0), 7).first()
    assert c.days_of_cover is None and c.status == "no_demand"


def test_missing_demand_row_is_no_demand(spark):
    c = inventory_cover(inv_df(spark, on_hand=10), demand_df(spark, 2.0, dt=D0 + timedelta(days=1)), 7).first()
    assert c.days_of_cover is None and c.status == "no_demand"


def test_low_cover_flag(spark):
    c = inventory_cover(inv_df(spark, on_hand=10), demand_df(spark, avg_28d=2.0), 7).first()
    assert c.days_of_cover == 5.0 and c.status == "low"


def test_ok_cover(spark):
    c = inventory_cover(inv_df(spark, on_hand=100), demand_df(spark, avg_28d=2.0), 7).first()
    assert c.days_of_cover == 50.0 and c.status == "ok"


def test_stockout_islands(spark):
    # on_hand by day: 5,0,0,3,0 with avg_28d=1.0 every day
    ev = stockout_events(inv_series(spark, [5, 0, 0, 3, 0]), demand_const(spark, 1.0)).orderBy("start_dt").collect()
    assert [(str(e.start_dt), e.days, e.lost_units_est) for e in ev] == [("2026-01-02", 2, 2.0), ("2026-01-05", 1, 1.0)]
    assert str(ev[0].end_dt) == "2026-01-03"


def test_zero_stock_without_demand_is_not_stockout(spark):
    assert stockout_events(inv_series(spark, [0, 0]), demand_const(spark, 0.0, n=2)).count() == 0
