"""Lab 02 — Skewed joins: AQE skew-join vs manual salting.

The sales fact is skewed on purpose: the top 1% of SKUs carry ~32% of rows. Joining sales to inventory on
(dt, product_id) with a shuffle join puts those hot SKUs into a handful of huge tasks.

Variants:
  1. AQE skew-join off    -> a few straggler tasks (UI > Stages > task duration max vs median)
  2. AQE skew-join on     -> final plan shows `SortMergeJoin(skew=true)`; hot partitions are split
  3. manual salting (x16) -> hot keys spread by a random salt; the small side is exploded 16x

Look for: final plan `skew=true` in variant 2; in the UI, compare max task time across the three.
Expected on medium: variants 2 and 3 beat 1; AQE gets most of the benefit with zero code changes.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _harness import LAKE, Variant, lab_args, lab_spark, run_variants  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

SALT = 16
NO_BROADCAST = {"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1"}


def _inputs(spark):
    sales = spark.read.format("delta").load(f"{LAKE}/silver/pos_sales").select("dt", "product_id", "qty")
    inv = spark.read.format("delta").load(f"{LAKE}/silver/inventory").select("dt", "product_id", "on_hand")
    return sales, inv


def plain(spark):
    sales, inv = _inputs(spark)
    return sales.join(inv, ["dt", "product_id"]).groupBy("dt").agg(F.sum(F.col("qty") * F.col("on_hand")).alias("x"))


def salted(spark):
    sales, inv = _inputs(spark)
    sales = sales.withColumn("salt", (F.rand(7) * SALT).cast("int"))
    inv = inv.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(SALT - 1))))
    return (sales.join(inv, ["dt", "product_id", "salt"])
            .groupBy("dt").agg(F.sum(F.col("qty") * F.col("on_hand")).alias("x")))


def main():
    args = lab_args(__doc__)
    spark = lab_spark("lab02-skew")
    # Lower the skew thresholds so the effect shows up even on small data.
    skew_on = {**NO_BROADCAST, "spark.sql.adaptive.skewJoin.enabled": "true",
               "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2",
               "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "16k" if args.smoke else "4m",
               "spark.sql.adaptive.advisoryPartitionSizeInBytes": "16k" if args.smoke else "4m"}
    tokens = ("skew=true",)
    run_variants(spark, [
        Variant("AQE skew-join off", {**NO_BROADCAST, "spark.sql.adaptive.skewJoin.enabled": "false"}, plain, tokens),
        Variant("AQE skew-join on", skew_on, plain, tokens),
        Variant(f"manual salting x{SALT}", {**NO_BROADCAST, "spark.sql.adaptive.skewJoin.enabled": "false"},
                salted, tokens),
    ], action="collect")


if __name__ == "__main__":
    main()
