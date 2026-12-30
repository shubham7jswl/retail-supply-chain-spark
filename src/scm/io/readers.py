"""One entry point, read_source(), for S3, local files and JDBC. Plain Spark reader calls underneath."""
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from scm import CONF, ROOT
from scm.config import load_yaml
from scm.schemas import SCHEMAS

CORRUPT = "_corrupt_record"


class SourceMissing(FileNotFoundError):
    def __init__(self, source: str, dt: date | None, path: str):
        self.source, self.dt, self.path = source, dt, path
        super().__init__(f"No source data for {source} on {dt} at {path}")


def load_sources() -> dict:
    return {k: v for k, v in load_yaml(CONF / "sources.yaml").items() if not k.startswith("_")}


def resolve_path(path: str) -> str:
    """s3a:// paths pass through; relative local paths resolve against the project root."""
    if "://" in path or Path(path).is_absolute():
        return path
    return str(ROOT / path)


def path_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).exists(p)


# ---------- files (s3 + local) ----------

def _read_files(spark: SparkSession, name: str, cfg: dict, dt: date | None) -> DataFrame:
    base = resolve_path(cfg["path"]).rstrip("/")
    path = f"{base}/dt={dt.isoformat()}" if dt else base
    if not path_exists(spark, path):
        raise SourceMissing(name, dt, path)
    fmt = cfg["format"]
    schema: StructType = SCHEMAS[cfg["schema"]]
    reader = spark.read.format(fmt)
    if fmt in ("csv", "json"):
        # PERMISSIVE keeps unparseable rows, with the raw text in _corrupt_record, so quality can quarantine them.
        # Note: Spark disallows queries whose only referenced column is _corrupt_record on a raw scan.
        schema = StructType(schema.fields + [StructField(CORRUPT, StringType(), True)])
        reader = reader.option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", CORRUPT)
    if fmt == "csv":
        reader = reader.option("header", "true")
    for k, v in cfg.get("options", {}).items():
        reader = reader.option(k, str(v))
    df = reader.schema(schema).load(path)
    if dt:
        df = df.withColumn("dt", F.lit(dt.isoformat()).cast("date"))
    return df


# ---------- jdbc ----------

def jdbc_options(cfg: dict) -> dict[str, str]:
    o = {"url": cfg["url"], "user": cfg["user"], "password": cfg["password"]}
    if "driver" in cfg:
        o["driver"] = cfg["driver"]
    if "query" in cfg:
        o["query"] = cfg["query"]
    else:
        o["dbtable"] = cfg["table"]
    mapping = {"partition_column": "partitionColumn", "lower_bound": "lowerBound",
               "upper_bound": "upperBound", "num_partitions": "numPartitions", "fetchsize": "fetchsize"}
    for k, opt in mapping.items():
        if cfg.get(k) is not None:
            o[opt] = str(cfg[k])
    return o


def _read_jdbc(spark: SparkSession, cfg: dict, dt: date | None) -> DataFrame:
    cfg = dict(cfg)
    if cfg.get("as_of_column") and dt:
        # Change-log table: one row per (key, change). The snapshot "as of dt" is the latest change <= dt.
        col, key = cfg["as_of_column"], cfg["key"]
        # Cutoff is midnight UTC (the timestamps are UTC); a bare date would use the JDBC session's time zone.
        cfg["table"] = (f"(select distinct on ({key}) * from {cfg['table']} "
                        f"where {col} < ((date '{dt}' + 1)::timestamp at time zone 'UTC') "
                        f"order by {key}, {col} desc) as t")
    if cfg.get("incremental_filter") and dt:
        # Wrap as a subquery so the filter runs in Postgres and partitioned reads still work.
        cfg["table"] = f"(select * from {cfg['table']} where {cfg['incremental_filter'].format(dt=dt)}) as t"
    if cfg.get("partition_column") and cfg.get("lower_bound") is None:
        # Bounds only decide how the id range is split into numPartitions strides; fetch them at read time.
        col = cfg["partition_column"]
        q = {k: v for k, v in cfg.items() if k in ("url", "user", "password", "driver")}
        q["query"] = f"select min({col}) as lo, max({col}) as hi from {cfg['table']}"
        row = spark.read.format("jdbc").options(**jdbc_options(q)).load().first()
        if row.lo is None:  # empty table: read without partitioning
            cfg = {k: v for k, v in cfg.items() if k not in ("partition_column", "num_partitions")}
        else:
            cfg["lower_bound"], cfg["upper_bound"] = row.lo, row.hi
    return spark.read.format("jdbc").options(**jdbc_options(cfg)).load()


def read_source(spark: SparkSession, name: str, dt: date | None = None, sources: dict | None = None) -> DataFrame:
    sources = sources if sources is not None else load_sources()
    cfg = sources[name]
    if cfg["type"] in ("s3", "local"):
        return _read_files(spark, name, cfg, dt)
    if cfg["type"] == "jdbc":
        return _read_jdbc(spark, cfg, dt)
    raise ValueError(f"Unknown source type {cfg['type']!r} for {name}")
