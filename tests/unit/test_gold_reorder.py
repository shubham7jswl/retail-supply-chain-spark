from datetime import date

import pytest

from scm.gold.reorder import reorder_recommendations

DT = date(2026, 1, 10)


def reorder_fixture(spark, on_hand=20, on_order=10):
    demand = spark.createDataFrame([(DT, 1, 100, 10.0, 2.0)],
                                   "dt date, warehouse_id int, product_id int, avg_28d double, std_28d double")
    inventory = spark.createDataFrame([(DT, 1, 100, on_hand, on_order)],
                                      "dt date, warehouse_id int, product_id int, on_hand int, on_order int")
    products = spark.createDataFrame([(100, 7, True)], "product_id int, supplier_id int, is_current boolean")
    suppliers = spark.createDataFrame([(7, 9, False), (7, 4, True)],
                                      "supplier_id int, lead_time_days int, is_current boolean")
    return demand, inventory, products, suppliers


def test_reorder_math(spark):
    # avg_28d=10, std_28d=2, lead=4, z=1.65 -> ss=6.6, rop=46.6; on_hand=20,on_order=10 -> qty=ceil(46.6+70-30)=87
    r = reorder_recommendations(*reorder_fixture(spark), dt=DT, z=1.65, review_days=7).first()
    assert r.reorder_point == pytest.approx(46.6) and r.recommend_qty == 87


def test_no_reorder_when_stock_sufficient(spark):
    assert reorder_recommendations(*reorder_fixture(spark, on_hand=100), dt=DT, z=1.65, review_days=7).count() == 0
