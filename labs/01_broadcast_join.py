"""Lab 01 — Broadcast vs sort-merge join.

Question: what does joining the big sales fact to the small products dimension cost when Spark shuffles
both sides (SortMergeJoin), compared with shipping products to every task (BroadcastHashJoin)?

Look for:
  * plan: `SortMergeJoin` with two `Exchange hashpartitioning` nodes, vs `BroadcastHashJoin` + `BroadcastExchange`
  * Spark UI (http://localhost:4040) > SQL: shuffle read/write bytes for each query
Expected on medium: the broadcast variant skips the shuffle of ~120M sales rows and runs several times faster.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _harness import LAKE, Variant, lab_args, lab_spark, run_variants  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def query(spark, hint: bool):
    sales = spark.read.format("delta").load(f"{LAKE}/silver/pos_sales")
    products = spark.read.format("delta").load(f"{LAKE}/silver/products").select("product_id", "category")
    products = F.broadcast(products) if hint else products
    return sales.join(products, "product_id").groupBy("category").agg(F.sum("amount").alias("revenue"))


def main():
    lab_args(__doc__)
    spark = lab_spark("lab01-broadcast")
    tokens = ("SortMergeJoin", "BroadcastHashJoin")
    run_variants(spark, [
        # -1 disables automatic broadcast (and AQE's runtime conversion), forcing a shuffle join.
        Variant("sort-merge (auto broadcast off)", {"spark.sql.autoBroadcastJoinThreshold": "-1",
                                                    "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1"},
                lambda s: query(s, hint=False), tokens),
        Variant("broadcast() hint", {"spark.sql.autoBroadcastJoinThreshold": "-1"},
                lambda s: query(s, hint=True), tokens),
    ], action="collect")


if __name__ == "__main__":
    main()
