"""Lab 07 — Caching and storage levels, and when caching hurts.

An expensive aggregate (demand per product across all days) is reused by three follow-up questions.
Without caching Spark recomputes it three times. MEMORY_AND_DISK keeps it after the first action;
DISK_ONLY trades memory for serialization + disk I/O. Caching something used once only costs.

Look for: UI > Storage tab (cached size, fraction in memory); total time per variant.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _harness import LAKE, lab_args, lab_spark, print_table, timed  # noqa: E402
from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def demand(spark):
    sales = spark.read.format("delta").load(f"{LAKE}/silver/pos_sales")
    return sales.groupBy("product_id").agg(F.sum("qty").alias("units"), F.countDistinct("store_id").alias("stores"))


def three_questions(df):
    df.orderBy(F.desc("units")).limit(10).collect()
    df.agg(F.avg("units"), F.stddev("units")).collect()
    df.filter("stores = 1").count()


def main():
    lab_args(__doc__)
    spark = lab_spark("lab07-caching")
    demand(spark).write.format("noop").mode("overwrite").save()  # warm-up, untimed
    results = []
    for name, level in [("no cache", None), ("MEMORY_AND_DISK", StorageLevel.MEMORY_AND_DISK),
                        ("DISK_ONLY", StorageLevel.DISK_ONLY)]:
        df = demand(spark)
        if level:
            df = df.persist(level)
        print(f"\n=== {name}")
        secs = timed("3 reuses", lambda: three_questions(df))
        results.append({"name": f"{name} (3 reuses)", "seconds": secs, "plan_contains": {}})
        if level:
            df.unpersist(blocking=True)
    df = demand(spark).persist(StorageLevel.MEMORY_AND_DISK)
    secs = timed("cache, use once", lambda: df.count())
    results.append({"name": "MEMORY_AND_DISK (used once)", "seconds": secs, "plan_contains": {}})
    df.unpersist(blocking=True)
    print_table(results)


if __name__ == "__main__":
    main()
