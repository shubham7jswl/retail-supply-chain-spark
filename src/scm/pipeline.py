"""Run one business date through bronze -> silver -> gold. Every step is idempotent for its date."""
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from scm.bronze.ingest import ingest
from scm.config import pipeline_conf
from scm.gold.demand import daily_demand
from scm.gold.inventory import inventory_cover, stockout_events
from scm.gold.reorder import reorder_recommendations
from scm.gold.supplier import supplier_performance
from scm.io.readers import SourceMissing, load_sources, path_exists, resolve_path
from scm.io.writers import write_delta
from scm.silver.conform import build_silver, require_partition

LAYERS = ("bronze", "silver", "gold")
HISTORY_DAYS = 34  # 28-day windows + a week of slack


def check_sources(spark: SparkSession, dt: date, sources: dict) -> None:
    """Fail before writing anything if a dated file source has no folder for dt."""
    for name, cfg in sources.items():
        if cfg["type"] in ("s3", "local") and cfg.get("daily", True):
            path = f"{resolve_path(cfg['path']).rstrip('/')}/dt={dt.isoformat()}"
            if not path_exists(spark, path):
                raise SourceMissing(name, dt, path)


def _silver(spark: SparkSession, lake: str, name: str) -> DataFrame:
    return spark.read.format("delta").load(f"{lake}/silver/{name}")


def build_gold(spark: SparkSession, dt: date, lake: str, th: dict) -> dict[str, int]:
    for name in ("pos_sales", "inventory"):
        require_partition(spark, lake, "silver", name, dt)
    lo = F.lit(dt - timedelta(days=HISTORY_DAYS))
    sales = _silver(spark, lake, "pos_sales").filter(F.col("dt").between(lo, F.lit(dt)))
    inventory = _silver(spark, lake, "inventory")
    stores = _silver(spark, lake, "stores")
    on_dt = f"dt = '{dt.isoformat()}'"

    demand = daily_demand(sales, stores).filter(F.col("dt") == F.lit(dt)).cache()
    write_delta(demand, f"{lake}/gold/daily_demand", partition_by=["dt"], replace_where=on_dt)

    inv_today = inventory.filter(F.col("dt") == F.lit(dt))
    cover = inventory_cover(inv_today, demand, th["cover_days"])
    write_delta(cover, f"{lake}/gold/inventory_cover", partition_by=["dt"], replace_where=on_dt)

    reorder = reorder_recommendations(demand, inv_today, _silver(spark, lake, "product_cost"),
                                      _silver(spark, lake, "suppliers"), dt, th["z"], th["review_days"])
    write_delta(reorder, f"{lake}/gold/reorder_recommendations", partition_by=["dt"], replace_where=on_dt)

    # Late shipments change recent days' supplier metrics, so recompute the lookback window too.
    lb = th["lookback_days"]
    pos, lines, ships = (_silver(spark, lake, n) for n in ("purchase_orders", "po_lines", "shipments"))
    products = _silver(spark, lake, "products")
    perf = None
    for i in range(lb, -1, -1):
        day = supplier_performance(pos, lines, ships, products, dt - timedelta(days=i))
        perf = day if perf is None else perf.unionByName(day)
    write_delta(perf, f"{lake}/gold/supplier_performance", partition_by=["as_of"],
                replace_where=f"as_of >= '{dt - timedelta(days=lb)}' and as_of <= '{dt}'")

    # Learning shortcut: stockout runs span days, so rebuild the whole (small) table from full history.
    all_demand = spark.read.format("delta").load(f"{lake}/gold/daily_demand")
    stockouts = stockout_events(inventory, all_demand)
    write_delta(stockouts, f"{lake}/gold/stockout_events")

    counts = {"daily_demand": demand.count(), "inventory_cover": cover.count(),
              "reorder_recommendations": reorder.count(),
              "supplier_performance": perf.filter(F.col("as_of") == F.lit(dt)).count(),
              "stockout_events": stockouts.count()}
    demand.unpersist()
    return counts


def run_day(spark: SparkSession, dt: date, layers: list[str], lake: str = "s3a://lake",
            sources: dict | None = None) -> dict[str, dict[str, int]]:
    sources = sources if sources is not None else load_sources()
    th = pipeline_conf()["thresholds"]
    out: dict[str, dict[str, int]] = {}
    if "bronze" in layers:
        check_sources(spark, dt, sources)
        out["bronze"] = {name: ingest(spark, name, dt, sources, lake)["rows"] for name in sources}
    if "silver" in layers:
        out["silver"] = build_silver(spark, dt, lake, th["lookback_days"])
    if "gold" in layers:
        out["gold"] = build_gold(spark, dt, lake, th)
    return out
