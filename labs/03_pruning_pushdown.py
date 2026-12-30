"""Lab 03 — Partition pruning (S3 Parquet) and predicate pushdown (JDBC).

S3: raw sales live in s3a://raw/pos_sales/dt=YYYY-MM-DD/. A filter on the partition column `dt` lets Spark
list and read only one folder. The same day expressed as to_date(txn_ts) = ... reads every folder.
JDBC: a simple comparison is pushed into Postgres' WHERE clause; the same test inside a Python UDF is not,
so every row crosses the wire first.

Look for:
  * `PartitionFilters: [isnotnull(dt#..), (dt#.. = ...)]` vs `PartitionFilters: []`
  * `PushedFilters: [*IsNotNull(ordered_qty), *GreaterThan(ordered_qty,400)]` vs no pushed filter + a
    `BatchEvalPython` node
  * UI > SQL > scan node: "number of files read" / "rows output"
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _harness import Variant, lab_args, lab_spark, run_variants  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import BooleanType, DateType, StructField, StructType  # noqa: E402

from scm.io.readers import jdbc_options, load_sources  # noqa: E402
from scm.schemas import SCHEMAS  # noqa: E402


def _sales(spark):
    schema = StructType(SCHEMAS["pos_sales"].fields + [StructField("dt", DateType())])  # copy, don't mutate
    return spark.read.schema(schema).parquet("s3a://raw/pos_sales")


def _a_day(spark) -> str:
    return str(_sales(spark).select(F.max("dt")).first()[0])


def _po_lines(spark):
    cfg = {k: v for k, v in load_sources()["po_lines"].items() if k in ("url", "user", "password", "driver", "table")}
    return spark.read.format("jdbc").options(**jdbc_options(cfg)).load()


def main():
    lab_args(__doc__)
    spark = lab_spark("lab03-pruning")
    day = _a_day(spark)
    big = F.udf(lambda q: q is not None and q > 400, BooleanType())
    run_variants(spark, [
        Variant(f"S3: filter on partition column dt = {day}", {},
                lambda s: _sales(s).filter(F.col("dt") == day).agg(F.sum("qty")), ("PartitionFilters: [isnotnull(dt",)),
        Variant("S3: same day via to_date(txn_ts) (no pruning)", {},
                lambda s: _sales(s).filter(F.to_date("txn_ts") == day).agg(F.sum("qty")),
                ("PartitionFilters: [isnotnull(dt",)),
        Variant("JDBC: ordered_qty > 400 (pushed down)", {},
                lambda s: _po_lines(s).filter("ordered_qty > 400").agg(F.count("*")), ("GreaterThan(ordered_qty,400)",)),
        Variant("JDBC: same test in a Python UDF (not pushed)", {},
                lambda s: _po_lines(s).filter(big("ordered_qty")).agg(F.count("*")), ("GreaterThan(ordered_qty,400)",)),
    ], action="collect")


if __name__ == "__main__":
    main()
