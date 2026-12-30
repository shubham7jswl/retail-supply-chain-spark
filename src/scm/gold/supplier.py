"""Gold: supplier lead time and on-time-in-full (OTIF), ranked within product category."""
from datetime import date, timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def _current(df: DataFrame) -> DataFrame:
    return df.filter("is_current") if "is_current" in df.columns else df


def as_of(df: DataFrame, dt: date) -> DataFrame:
    """SCD2 rows valid on dt (falls back to current rows for tables without validity columns)."""
    if "valid_from" in df.columns:
        return df.filter((F.col("valid_from") <= F.lit(dt)) &
                         (F.col("valid_to").isNull() | (F.col("valid_to") >= F.lit(dt))))
    return _current(df)


def supplier_performance(pos: DataFrame, lines: DataFrame, shipments: DataFrame, products: DataFrame,
                         as_of: date, window_days: int = 30) -> DataFrame:
    """Columns: as_of, supplier_id, category, lead_time_p50, lead_time_p90, otif_pct, rank_in_category.

    Counts PO lines ordered in (as_of - window_days, as_of] that were delivered, or are past their promised
    date (undelivered and overdue = not on time). Lines still within their promise window are left out.
    """
    po = pos.filter((F.col("order_date") > F.lit(as_of - timedelta(days=window_days))) &
                    (F.col("order_date") <= F.lit(as_of)))
    deliveries = (shipments.filter((F.col("event_type") == "delivered") & (F.col("event_date") <= F.lit(as_of)))
                  .groupBy("po_id", "product_id")
                  .agg(F.min("event_date").alias("delivered_date"), F.sum("qty").alias("delivered_qty")))
    j = (lines.join(po, "po_id").join(deliveries, ["po_id", "product_id"], "left")
         .filter(F.col("delivered_date").isNotNull() | (F.col("promised_date") < F.lit(as_of)))
         .join(_current(products).select("product_id", "category"), "product_id"))
    otif = (F.col("delivered_date").isNotNull() & (F.col("delivered_date") <= F.col("promised_date")) &
            (F.coalesce("delivered_qty", F.lit(0)) >= F.col("ordered_qty")))
    lead = F.datediff("delivered_date", "order_date")
    agg = (j.groupBy("supplier_id", "category")
           .agg(F.percentile_approx(lead, 0.5).alias("lead_time_p50"),
                F.percentile_approx(lead, 0.9).alias("lead_time_p90"),
                (F.avg(otif.cast("double")) * 100).alias("otif_pct")))
    w = Window.partitionBy("category").orderBy(F.col("otif_pct").desc())
    return agg.select(F.lit(as_of).alias("as_of"), "supplier_id", "category", "lead_time_p50", "lead_time_p90",
                      "otif_pct", F.dense_rank().over(w).alias("rank_in_category"))
