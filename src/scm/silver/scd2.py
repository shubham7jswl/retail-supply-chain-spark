"""Slowly Changing Dimension type 2 with a single Delta MERGE."""
from datetime import date, timedelta

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def _hash(cols: list[str]):
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in cols]), 256)


def scd2_merge(spark: SparkSession, updates: DataFrame, path: str, key: str, tracked: list[str],
               effective_date: date) -> None:
    eff = F.lit(effective_date)
    updates = updates.withColumn("row_hash", _hash(tracked))
    if not DeltaTable.isDeltaTable(spark, path):
        (updates.withColumn("valid_from", eff).withColumn("valid_to", F.lit(None).cast("date"))
         .withColumn("is_current", F.lit(True)).write.format("delta").save(path))
        return

    target = DeltaTable.forPath(spark, path)
    latest = target.toDF().agg(F.max("valid_from")).first()[0]
    if latest is not None and effective_date < latest:
        # History already goes past this date (a rerun of an older day): merging it again would close
        # newer rows with valid_to < valid_from. The changes for this day are already recorded.
        return
    current = target.toDF().filter("is_current").select(key, F.col("row_hash").alias("_cur_hash"))
    # Keys whose tracked values changed need two actions: close the old row (matched by merge key) and
    # insert the new version. The second copy gets a NULL merge key so it never matches and is inserted.
    changed = updates.join(current, key).filter(F.col("row_hash") != F.col("_cur_hash")).drop("_cur_hash")
    staged = (updates.withColumn("_merge_key", F.col(key))
              .unionByName(changed.withColumn("_merge_key", F.lit(None).cast(updates.schema[key].dataType))))

    insert_values = {c: f"s.{c}" for c in updates.columns}
    insert_values.update({"valid_from": f"DATE'{effective_date}'", "valid_to": "CAST(NULL AS DATE)",
                          "is_current": "true"})
    (target.alias("t")
     .merge(staged.alias("s"), f"t.{key} = s._merge_key AND t.is_current")
     .whenMatchedUpdate(condition="t.row_hash <> s.row_hash",
                        set={"is_current": "false",
                             "valid_to": f"DATE'{effective_date - timedelta(days=1)}'"})
     .whenNotMatchedInsert(values=insert_values)
     .execute())
