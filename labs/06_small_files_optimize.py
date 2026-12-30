"""Lab 06 — Small files and Delta OPTIMIZE / Z-ORDER.

Bronze inventory is landed as one small CSV-derived file per warehouse per day: lots of tiny files.
Every file costs a listing + open + footer read. OPTIMIZE compacts them; ZORDER BY (product_id) also
clusters rows so a filter on product_id can skip whole files using per-file min/max stats.

The lab works on a copy (s3a://lake/_labs/inventory_copy) so it can be rerun.
Look for: numFiles before/after; UI > SQL > scan node "number of files read" for the point lookup.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _harness import LAKE, Variant, lab_args, lab_spark, run_variants, timed  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

COPY = f"{LAKE}/_labs/inventory_copy"


def num_files(spark) -> int:
    return spark.sql(f"DESCRIBE DETAIL delta.`{COPY}`").first().numFiles


def lookup(spark):
    return spark.read.format("delta").load(COPY).filter(F.col("product_id") == 42).agg(F.sum("on_hand"))


def main():
    lab_args(__doc__)
    spark = lab_spark("lab06-small-files")
    src = spark.read.format("delta").load(f"{LAKE}/bronze/inventory_snapshots")
    # Recreate the copy with the same small-file layout: one file per (dt, warehouse).
    src.repartition("dt", "warehouse_id").write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").partitionBy("dt").save(COPY)
    print(f"files before OPTIMIZE: {num_files(spark)}")
    before = run_variants(spark, [Variant("point lookup, many small files", {}, lookup)], action="collect",
                          show_plan=False)
    timed("OPTIMIZE ... ZORDER BY (product_id)",
          lambda: spark.sql(f"OPTIMIZE delta.`{COPY}` ZORDER BY (product_id)").collect())
    print(f"files after OPTIMIZE: {num_files(spark)}")
    after = run_variants(spark, [Variant("point lookup, compacted + z-ordered", {}, lookup)], action="collect",
                         show_plan=False)
    print(f"\nlookup: {before[0]['seconds']:.2f}s -> {after[0]['seconds']:.2f}s")


if __name__ == "__main__":
    main()
