"""Delta + JDBC sinks."""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from scm import CONF
from scm.config import load_yaml


def write_delta(df: DataFrame, path: str, partition_by: list[str] | None = None,
                replace_where: str | None = None, mode: str = "overwrite") -> None:
    w = df.write.format("delta").mode(mode)
    if partition_by:
        w = w.partitionBy(*partition_by)
    if replace_where:
        # Only the matching partition is replaced: rerunning a date is idempotent.
        # Delta 4.0 + Spark 4: BETWEEN in replaceWhere hits an INTERNAL_ERROR; use >= / <= instead.
        w = w.option("replaceWhere", replace_where)
    w.save(path)


def merge_delta(spark: SparkSession, df: DataFrame, path: str, keys: list[str]) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").save(path)
        return
    cond = " and ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), cond)
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def jdbc_conn() -> dict:
    return load_yaml(CONF / "sources.yaml")["_jdbc"]


def write_jdbc(df: DataFrame, cfg: dict, mode: str = "overwrite") -> None:
    """cfg: a jdbc source entry from sources.yaml (url, user, password, driver, table)."""
    (df.write.format("jdbc").mode(mode).option("url", cfg["url"]).option("user", cfg["user"])
     .option("password", cfg["password"]).option("driver", cfg["driver"]).option("dbtable", cfg["table"])
     .option("truncate", "true").option("batchsize", 10000).save())
