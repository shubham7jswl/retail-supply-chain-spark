"""Lab 04 — JDBC read parallelism: numPartitions and fetchsize.

Without partitionColumn, Spark reads a table through ONE connection in ONE task. With
partitionColumn/lowerBound/upperBound/numPartitions it issues N range queries in parallel.
fetchsize controls rows per round trip (the Postgres driver default is to fetch everything at once).

Look for: UI > Stages > number of tasks in the scan stage (1 vs 4 vs 16) and their durations;
Postgres sees N concurrent `SELECT ... WHERE po_line_id >= x AND po_line_id < y` queries.
Expected on medium (~3.6M po_lines): 4-8 partitions is the sweet spot on a laptop; 16 adds overhead.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _harness import Variant, lab_args, lab_spark, run_variants  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from scm.io.readers import jdbc_options, load_sources  # noqa: E402


def _base():
    return {k: v for k, v in load_sources()["po_lines"].items() if k in ("url", "user", "password", "driver", "table")}


def reader(n: int | None, fetchsize: int = 10000):
    def build(spark):
        cfg = {**_base(), "fetchsize": fetchsize}
        if n:
            q = {**_base(), "query": "select min(po_line_id) lo, max(po_line_id) hi from po_lines"}
            q.pop("table")
            b = spark.read.format("jdbc").options(**jdbc_options(q)).load().first()
            cfg.update(partition_column="po_line_id", lower_bound=b.lo, upper_bound=b.hi, num_partitions=n)
        df = spark.read.format("jdbc").options(**jdbc_options(cfg)).load()
        print(f"  partitions: {df.rdd.getNumPartitions()}")
        return df.groupBy((F.col("product_id") % 10).alias("bucket")).agg(F.sum("ordered_qty"))
    return build


def main():
    lab_args(__doc__)
    spark = lab_spark("lab04-jdbc")
    run_variants(spark, [
        Variant("single connection", {}, reader(None)),
        Variant("numPartitions=4", {}, reader(4)),
        Variant("numPartitions=16", {}, reader(16)),
        Variant("numPartitions=4, fetchsize=100", {}, reader(4, fetchsize=100)),
    ], action="collect", show_plan=False)


if __name__ == "__main__":
    main()
