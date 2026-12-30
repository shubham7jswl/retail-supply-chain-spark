"""Gold: inventory days-of-cover and stockout runs (gaps-and-islands)."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from scm.gold.demand import day_idx, safe_div

KEYS = ["dt", "warehouse_id", "product_id"]


def inventory_cover(inventory: DataFrame, demand: DataFrame, threshold_days: int) -> DataFrame:
    """Columns: dt, warehouse_id, product_id, on_hand, avg_28d, days_of_cover, status (no_demand|low|ok)."""
    j = (inventory.select(*KEYS, "on_hand").join(demand.select(*KEYS, "avg_28d"), KEYS, "left")
         .withColumn("avg_28d", F.coalesce("avg_28d", F.lit(0.0))))
    cover = safe_div(F.col("on_hand").cast("double"), F.col("avg_28d"))
    return j.select(*KEYS, "on_hand", "avg_28d", cover.alias("days_of_cover")).withColumn(
        "status", F.when(F.col("days_of_cover").isNull(), "no_demand")
                   .when(F.col("days_of_cover") < threshold_days, "low").otherwise("ok"))


def stockout_events(inventory: DataFrame, demand: DataFrame) -> DataFrame:
    """Columns: warehouse_id, product_id, start_dt, end_dt, days, lost_units_est.

    A stockout day has zero on hand while there is demand. Consecutive days form one event:
    day_idx - row_number() is constant within a run of consecutive days (the "island" id).
    """
    out = (inventory.select(*KEYS, "on_hand").join(demand.select(*KEYS, "avg_28d"), KEYS)
           .filter((F.col("on_hand") == 0) & (F.col("avg_28d") > 0)))
    w = Window.partitionBy("warehouse_id", "product_id").orderBy("dt")
    islands = out.withColumn("_grp", day_idx() - F.row_number().over(w))
    return (islands.groupBy("warehouse_id", "product_id", "_grp")
            .agg(F.min("dt").alias("start_dt"), F.max("dt").alias("end_dt"), F.count("*").cast("int").alias("days"),
                 F.sum("avg_28d").alias("lost_units_est"))
            .drop("_grp"))
