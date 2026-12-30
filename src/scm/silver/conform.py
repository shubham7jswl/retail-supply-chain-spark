"""Silver: cleaned, de-duplicated, conformed tables built from bronze."""
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from scm.io.readers import SourceMissing, path_exists
from scm.io.writers import merge_delta, write_delta
from scm.schemas import SCHEMAS
from scm.silver.scd2 import scd2_merge


def dedupe_latest(df: DataFrame, key: str, order_col: str) -> DataFrame:
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def _bronze(spark: SparkSession, lake: str, name: str, dt_from: date, dt_to: date | None = None) -> DataFrame:
    dt_to = dt_to or dt_from
    return (spark.read.format("delta").load(f"{lake}/bronze/{name}")
            .filter(F.col("dt").between(F.lit(dt_from), F.lit(dt_to))))


def _cols(name: str) -> list[str]:
    return [f.name for f in SCHEMAS[name]]


def build_silver_shipments(spark: SparkSession, dt: date, lake: str, lookback_days: int) -> int:
    # Re-read the last few landing days: a re-sent event can arrive in a later file than its first copy.
    src = _bronze(spark, lake, "shipments", dt - timedelta(days=lookback_days), dt)
    latest = dedupe_latest(src, "event_id", "event_ts")
    out = latest.select(*_cols("shipments"), F.to_date("event_ts").alias("event_date"),
                        F.col("dt").alias("landing_dt"))
    merge_delta(spark, out, f"{lake}/silver/shipments", ["event_id"])
    return out.count()


def require_partition(spark: SparkSession, lake: str, layer: str, name: str, dt: date) -> None:
    """Raise SourceMissing unless {lake}/{layer}/{name} has rows for dt (checked before any write)."""
    path = f"{lake}/{layer}/{name}"
    if not path_exists(spark, f"{path}/_delta_log") or \
            spark.read.format("delta").load(path).filter(F.col("dt") == F.lit(dt)).limit(1).count() == 0:
        raise SourceMissing(f"{layer} {name}", dt, path)


def build_silver(spark: SparkSession, dt: date, lake: str, lookback_days: int) -> dict[str, int]:
    # Without this, a date that never went through bronze would overwrite silver dims with empty tables.
    for name in ("pos_sales", "suppliers", "products", "stores", "warehouses", "inventory_snapshots"):
        require_partition(spark, lake, "bronze", name, dt)
    counts: dict[str, int] = {}
    where = f"dt = '{dt.isoformat()}'"

    # Reference data: history (SCD2) for the attributes that drive KPIs, current snapshot for the rest.
    sup = _bronze(spark, lake, "suppliers", dt).select(*_cols("suppliers"))
    scd2_merge(spark, sup, f"{lake}/silver/suppliers", "supplier_id", ["lead_time_days"], dt)
    counts["suppliers"] = sup.count()

    prod = _bronze(spark, lake, "products", dt).select(*_cols("products"))
    cost = prod.select("product_id", "supplier_id", "unit_cost", "unit_price")
    scd2_merge(spark, cost, f"{lake}/silver/product_cost", "product_id", ["unit_cost", "unit_price"], dt)
    write_delta(prod, f"{lake}/silver/products")
    counts["products"] = prod.count()
    for name in ("stores", "warehouses"):
        df = _bronze(spark, lake, name, dt).select(*_cols(name))
        write_delta(df, f"{lake}/silver/{name}")
        counts[name] = df.count()

    # Facts.
    sales = (_bronze(spark, lake, "pos_sales", dt)
             .select(*_cols("pos_sales"), (F.col("qty") * F.col("unit_price")).cast("decimal(12,2)").alias("amount"),
                     "dt"))
    write_delta(sales, f"{lake}/silver/pos_sales", partition_by=["dt"], replace_where=where)
    counts["pos_sales"] = sales.count()

    inv = _bronze(spark, lake, "inventory_snapshots", dt).select(*_cols("inventory_snapshots"), "dt")
    write_delta(inv, f"{lake}/silver/inventory", partition_by=["dt"], replace_where=where)
    counts["inventory"] = inv.count()

    counts["shipments"] = build_silver_shipments(spark, dt, lake, lookback_days)

    for name, key in (("purchase_orders", "po_id"), ("po_lines", "po_line_id")):
        df = _bronze(spark, lake, name, dt).select(*_cols(name))
        merge_delta(spark, df, f"{lake}/silver/{name}", [key])
        counts[name] = df.count()
    return counts
