"""Lab 05 — spark.sql.shuffle.partitions and AQE partition coalescing.

A groupBy shuffles into `spark.sql.shuffle.partitions` partitions (default 200). Too few -> huge tasks that
spill; too many -> thousands of tiny tasks and scheduling overhead. AQE looks at actual shuffle sizes and
merges small partitions after the fact.

Look for: final plan `AQEShuffleRead coalesced` in the AQE variant; UI > Stages > task count per stage.
Expected: AQE off + 2000 partitions is slowest on small data; AQE on makes the setting mostly irrelevant.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _harness import LAKE, Variant, lab_args, lab_spark, run_variants  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def query(spark):
    sales = spark.read.format("delta").load(f"{LAKE}/silver/pos_sales")
    return (sales.groupBy("store_id", "product_id").agg(F.sum("qty").alias("units"))
            .groupBy("store_id").agg(F.max("units").alias("best_seller_units")))


def main():
    lab_args(__doc__)
    spark = lab_spark("lab05-shuffle")
    tok = ("AQEShuffleRead",)
    run_variants(spark, [
        Variant("AQE off, 200 partitions", {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "200"},
                query, tok),
        Variant("AQE off, 2000 partitions", {"spark.sql.adaptive.enabled": "false",
                                             "spark.sql.shuffle.partitions": "2000"}, query, tok),
        Variant("AQE on, 2000 partitions (coalesced)", {"spark.sql.adaptive.enabled": "true",
                                                         "spark.sql.adaptive.coalescePartitions.enabled": "true",
                                                         "spark.sql.shuffle.partitions": "2000"}, query, tok),
    ], action="collect")


if __name__ == "__main__":
    main()
