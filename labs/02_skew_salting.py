"""Lab 02 — Skewed joins: AQE skew-join vs manual salting.

The sales fact is skewed on purpose: product_id = 1 + floor(n * u^4), so product 1 alone carries ~8% of all
sales on medium (~21% on tiny). Joining sales to the product catalogue on product_id with a *shuffle* join
puts every sale of product 1 into one shuffle partition: one straggler task, many idle cores.

Variants:
  1. AQE skew-join off    -> one huge partition (UI > Stages > task duration max vs median)
  2. AQE skew-join on     -> final plan shows `SortMergeJoin(skew=true)` and `AQEShuffleRead ... skewed`;
                             the hot partition is split, the small side's matching partition replicated
  3. manual salting (x16) -> a random salt spreads the hot key; the small side is exploded 16x

Broadcast is disabled throughout (it would sidestep the shuffle and the skew entirely — see lab 01).
Look for: `skew=true` in variant 2's final plan; compare max task time across the three in the UI.
Expected on medium: 2 and 3 beat 1; AQE gets most of the benefit with no code changes.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _harness import LAKE, Variant, lab_args, lab_spark, run_variants  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

SALT = 16
NO_BROADCAST = {"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1"}


def _inputs(spark):
    sales = spark.read.format("delta").load(f"{LAKE}/silver/pos_sales").select("product_id", "qty")
    products = spark.read.format("delta").load(f"{LAKE}/silver/products").select("product_id", "category", "unit_cost")
    return sales, products


def _cost_by_category(joined):
    return joined.groupBy("category").agg(F.sum(F.col("qty") * F.col("unit_cost")).alias("cogs"))


def plain(spark):
    sales, products = _inputs(spark)
    return _cost_by_category(sales.join(products, "product_id"))


def salted(spark):
    sales, products = _inputs(spark)
    sales = sales.withColumn("salt", (F.rand(7) * SALT).cast("int"))
    products = products.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(SALT - 1))))
    return _cost_by_category(sales.join(products, ["product_id", "salt"]))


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
