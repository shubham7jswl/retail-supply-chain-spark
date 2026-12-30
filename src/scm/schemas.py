"""Explicit schemas for every dataset. Nothing in the pipeline uses inferSchema."""
from pyspark.sql.types import (BooleanType, DateType, DecimalType, DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType, TimestampType)


def _s(*fields) -> StructType:
    return StructType([StructField(n, t, True) for n, t in fields])


MONEY = DecimalType(10, 2)

SCHEMAS: dict[str, StructType] = {
    "suppliers": _s(("supplier_id", IntegerType()), ("name", StringType()), ("country", StringType()),
                    ("lead_time_days", IntegerType()), ("updated_at", TimestampType())),
    "products": _s(("product_id", IntegerType()), ("sku", StringType()), ("category", StringType()),
                   ("supplier_id", IntegerType()), ("unit_cost", MONEY), ("unit_price", MONEY),
                   ("updated_at", TimestampType())),
    "stores": _s(("store_id", IntegerType()), ("region", StringType()), ("warehouse_id", IntegerType()),
                 ("is_mega", BooleanType())),
    "warehouses": _s(("warehouse_id", IntegerType()), ("region", StringType())),
    "purchase_orders": _s(("po_id", LongType()), ("supplier_id", IntegerType()), ("warehouse_id", IntegerType()),
                          ("order_date", DateType()), ("promised_date", DateType())),
    "po_lines": _s(("po_line_id", LongType()), ("po_id", LongType()), ("product_id", IntegerType()),
                   ("ordered_qty", IntegerType())),
    "pos_sales": _s(("txn_id", LongType()), ("txn_ts", TimestampType()), ("store_id", IntegerType()),
                    ("product_id", IntegerType()), ("qty", IntegerType()), ("unit_price", MONEY)),
    "shipments": _s(("event_id", StringType()), ("po_id", LongType()), ("product_id", IntegerType()),
                    ("warehouse_id", IntegerType()), ("event_type", StringType()), ("event_ts", TimestampType()),
                    ("qty", IntegerType())),
    "inventory_snapshots": _s(("snapshot_date", DateType()), ("warehouse_id", IntegerType()),
                              ("product_id", IntegerType()), ("on_hand", IntegerType()), ("on_order", IntegerType())),
    "calendar": _s(("date", DateType()), ("day_of_week", IntegerType()), ("is_holiday", BooleanType()),
                   ("is_weekend", BooleanType())),
    "promotions": _s(("promo_id", IntegerType()), ("product_id", IntegerType()), ("start_date", DateType()),
                     ("end_date", DateType()), ("discount_pct", DoubleType())),
}
