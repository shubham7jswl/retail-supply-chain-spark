"""Lab 08 — Window functions: partitioning choice and spill.

A window over partitionBy(product_id) puts every sale of a hot SKU into one partition: one huge sort buffer.
partitionBy(store_id, product_id) spreads the same work across many more, smaller groups.
We lower `spark.sql.windowExec.buffer.spill.threshold` so the window buffer spills to disk even on small
data (in local mode there are no separate executors whose memory we could shrink).

Look for: UI > SQL > Window node "spill size"; UI > Stages > max vs median task time.
Expected: the coarse partitioning spills far more and has a long straggler task on the hot SKU.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _harness import LAKE, Variant, lab_args, lab_spark, run_variants  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

SPILL = {"spark.sql.windowExec.buffer.spill.threshold": "4096",
         "spark.sql.windowExec.buffer.in.memory.threshold": "4096"}


def running_units(*keys):
    def build(spark):
        sales = spark.read.format("delta").load(f"{LAKE}/silver/pos_sales")
        w = Window.partitionBy(*keys).orderBy("txn_ts").rowsBetween(Window.unboundedPreceding, 0)
        return sales.withColumn("running_units", F.sum("qty").over(w)) \
            .groupBy("store_id").agg(F.max("running_units"))
    return build


def main():
    lab_args(__doc__)
    spark = lab_spark("lab08-window")
    run_variants(spark, [
        Variant("partitionBy(product_id) — hot SKUs in one group", SPILL, running_units("product_id")),
        Variant("partitionBy(store_id, product_id)", SPILL, running_units("store_id", "product_id")),
    ], action="collect")


if __name__ == "__main__":
    main()
