"""Bronze: land each source as-is in Delta, with ingest metadata, one dt partition per run."""
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from scm.io.readers import read_source
from scm.io.writers import write_delta
from scm.quality import RULES, apply_expectations


def ingest(spark: SparkSession, name: str, dt: date, sources: dict, lake: str = "s3a://lake") -> dict[str, int]:
    cfg = sources[name]
    is_jdbc = cfg["type"] == "jdbc"
    daily = is_jdbc or cfg.get("daily", True)
    df = read_source(spark, name, dt if daily else None, sources)
    if is_jdbc or not daily:
        df = df.withColumn("dt", F.lit(dt.isoformat()).cast("date"))
    if cfg["type"] == "jdbc":
        df = df.withColumn("_file", F.lit(f"jdbc:{cfg['table']}"))
    else:
        df = df.withColumn("_file", F.col("_metadata.file_path"))
    df = df.withColumn("_ingest_ts", F.current_timestamp()).withColumn("_source", F.lit(name))

    # Persist the parsed rows once: good + bad are two filters over the same scan.
    df = df.persist()
    try:
        good, bad = apply_expectations(df, RULES.get(name, []))
        where = f"dt = '{dt.isoformat()}'"
        write_delta(good, f"{lake}/bronze/{name}", partition_by=["dt"], replace_where=where)
        write_delta(bad, f"{lake}/bronze/_quarantine/{name}", partition_by=["dt"], replace_where=where)
        return {"rows": good.count(), "quarantined": bad.count()}
    finally:
        df.unpersist()
