"""Gold: daily demand per warehouse x product, with calendar-day rolling windows."""
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

def day_idx(col: str = "dt") -> Column:
    return F.datediff(F.col(col), F.lit("1970-01-01"))


def safe_div(num: Column, den: Column) -> Column:
    """NULL instead of a divide-by-zero error (Spark 4 runs in ANSI mode)."""
    return F.when(den != 0, num / den)


def daily_demand(sales: DataFrame, stores: DataFrame) -> DataFrame:
    """Columns: dt, warehouse_id, product_id, units, avg_7d, avg_28d, std_28d, wow_change.

    Demand is rolled up to the warehouse (inventory's grain). Every day in the input's range gets a row,
    including days with no sales (units = 0), so rolling windows count calendar days, not rows.
    Near the start of the data a window has fewer days available than its length: averages divide by the
    days available (not 7/28), so the first weeks are not underestimated.
    """
    agg = (sales.join(F.broadcast(stores.select("store_id", "warehouse_id")), "store_id")
           .groupBy("dt", "warehouse_id", "product_id").agg(F.sum("qty").cast("long").alias("units")))
    bounds = agg.agg(F.min("dt").alias("lo"), F.max("dt").alias("hi"))
    days = bounds.select(F.explode(F.sequence("lo", "hi")).alias("dt"))
    grid = agg.select("warehouse_id", "product_id").distinct().crossJoin(days)
    d = (grid.join(agg, ["dt", "warehouse_id", "product_id"], "left")
         .withColumn("units", F.coalesce("units", F.lit(0)).cast("long"))
         .withColumn("_day", day_idx())
         .crossJoin(bounds.select(day_idx("lo").alias("_first")))
         .withColumn("_avail", F.col("_day") - F.col("_first") + 1))

    by_item = Window.partitionBy("warehouse_id", "product_id").orderBy("_day")
    w7, w28 = by_item.rangeBetween(-6, 0), by_item.rangeBetween(-27, 0)
    last_week = by_item.rangeBetween(-7, -7)

    n7 = F.least(F.col("_avail"), F.lit(7)).cast("double")
    n28 = F.least(F.col("_avail"), F.lit(28)).cast("double")
    s28, sq28 = F.sum("units").over(w28), F.sum(F.col("units") * F.col("units")).over(w28)
    avg28 = s28 / n28
    # Sample variance over the days available; a single day has no spread (0, not a divide error).
    var28 = F.when(n28 > 1, F.greatest((sq28 - n28 * avg28 * avg28) / (n28 - 1), F.lit(0.0))).otherwise(F.lit(0.0))
    prev = F.sum("units").over(last_week)
    return d.select(
        "dt", "warehouse_id", "product_id", "units",
        (F.sum("units").over(w7) / n7).alias("avg_7d"),
        avg28.alias("avg_28d"),
        F.sqrt(var28).alias("std_28d"),
        F.when(prev > 0, F.col("units") / prev - 1).alias("wow_change"),
    )
