"""Gold: reorder point and recommended order quantity per warehouse x product."""
from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from scm.gold.supplier import _current


def reorder_recommendations(demand: DataFrame, inventory: DataFrame, products: DataFrame, suppliers: DataFrame,
                            dt: date, z: float, review_days: int) -> DataFrame:
    """Columns: dt, warehouse_id, product_id, reorder_point, on_hand, on_order, recommend_qty.

    safety_stock  = z * std_28d * sqrt(lead_time_days)
    reorder_point = avg_28d * lead_time_days + safety_stock
    recommend_qty = max(0, ceil(reorder_point + avg_28d * review_days - (on_hand + on_order)))
    Only rows below their reorder point are returned.
    """
    keys = ["dt", "warehouse_id", "product_id"]
    lead = (_current(products).select("product_id", "supplier_id")
            .join(_current(suppliers).select("supplier_id", "lead_time_days"), "supplier_id")
            .select("product_id", "lead_time_days"))
    j = (inventory.filter(F.col("dt") == F.lit(dt)).select(*keys, "on_hand", "on_order")
         .join(demand.filter(F.col("dt") == F.lit(dt)).select(*keys, "avg_28d", "std_28d"), keys)
         .join(F.broadcast(lead), "product_id"))
    ss = F.lit(z) * F.col("std_28d") * F.sqrt(F.col("lead_time_days").cast("double"))
    rop = F.col("avg_28d") * F.col("lead_time_days") + ss
    position = F.col("on_hand") + F.col("on_order")
    return (j.withColumn("reorder_point", rop)
            .filter(position < F.col("reorder_point"))
            .select(*keys, "reorder_point", "on_hand", "on_order",
                    F.greatest(F.lit(0), F.ceil(F.col("reorder_point") + F.col("avg_28d") * review_days - position))
                    .cast("int").alias("recommend_qty")))
