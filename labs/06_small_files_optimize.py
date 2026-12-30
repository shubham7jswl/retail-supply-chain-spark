"""Lab 06 — Small files and Delta OPTIMIZE / Z-ORDER.

Bronze inventory lands as one small file per warehouse per day: lots of tiny files. Every file costs a
listing + open + footer read. OPTIMIZE compacts them; ZORDER BY (product_id) also clusters rows so each
output file covers a narrow product_id range, and a filter on product_id can skip whole files using the
per-file min/max statistics in the Delta log (data skipping).

The lab works on an unpartitioned copy (s3a://lake/_labs/inventory_copy) so it can be rerun, and caps the
OPTIMIZE output file size so Z-ordering produces several files (with the 1 GB default a laptop-sized table
becomes one file and nothing can be skipped).
Look for: numFiles before/after, and "files read by lookup" — the files the product_id = 42 scan touched.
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


def files_read(spark) -> int:
    """Distinct files that survive data skipping for the lookup (what the scan actually opens)."""
    df = spark.read.format("delta").load(COPY).filter(F.col("product_id") == 42)
    return df.select(F.input_file_name()).distinct().count()


def main():
    args = lab_args(__doc__)
    spark = lab_spark("lab06-small-files")
    spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(64 * 1024 if args.smoke else 16 * 1024 ** 2))
    src = spark.read.format("delta").load(f"{LAKE}/bronze/inventory_snapshots")
    # Recreate the copy with the same small-file layout: one file per (dt, warehouse), no partition columns.
    # An explicit partition count stops AQE from coalescing the tiny partitions back into one file.
    n = src.select("dt", "warehouse_id").distinct().count()
    src.repartition(n, "dt", "warehouse_id").write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").save(COPY)
    before_files, before_read = num_files(spark), files_read(spark)
    print(f"files before OPTIMIZE: {before_files}")
    before = run_variants(spark, [Variant("point lookup, many small files", {}, lookup)], action="collect",
                          show_plan=False)
    timed("OPTIMIZE ... ZORDER BY (product_id)",
          lambda: spark.sql(f"OPTIMIZE delta.`{COPY}` ZORDER BY (product_id)").collect())
    after_files, after_read = num_files(spark), files_read(spark)
    print(f"files after OPTIMIZE: {after_files}")
    after = run_variants(spark, [Variant("point lookup, compacted + z-ordered", {}, lookup)], action="collect",
                         show_plan=False)
    print(f"\nfiles in table: {before_files} -> {after_files}")
    print(f"files read by lookup: {before_read} -> {after_read}")
    print(f"lookup time: {before[0]['seconds']:.2f}s -> {after[0]['seconds']:.2f}s")


if __name__ == "__main__":
    main()
