"""Fact generators. Pure functions of (profile, seed, date). Skew and messiness are deliberate."""
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from scm.config import Profile
from scm.generate.dims import conform, epoch, gen_products, gen_suppliers, h, uniform

MEGA_STORES = 3
MEGA_SHARE = 0.30       # share of transactions at the 3 mega stores
SKU_SKEW_POWER = 4      # product_id = 1 + floor(n * u^4): top 1% of SKUs get ~32% of sales
HOLIDAY_MULTIPLIER = 3
LATE_PCT = 10           # % of shipment events landing 1-3 days after they happened
DUP_PCT = 1             # % of shipment events re-sent with the same event_id
SHORT_PCT = 5           # % of deliveries short by 1-20%
PO_WINDOW_DAYS = 30     # shipments landing on dt come from POs ordered in the last 30 days


def _day_idx(dt: date):
    return F.lit((dt - date(1970, 1, 1)).days)


def gen_pos_sales(spark: SparkSession, p: Profile, seed: int, dt: date, is_holiday: bool) -> DataFrame:
    n = p.sales_per_day * (HOLIDAY_MULTIPLIER if is_holiday else 1)
    d = _day_idx(dt)
    u_sku = uniform("id", d, F.lit(seed), F.lit("sku"))
    u_store = uniform("id", d, F.lit(seed), F.lit("store"))
    others = max(p.n_stores - MEGA_STORES, 1)
    store = F.when(u_store < MEGA_SHARE, 1 + F.floor(u_store / MEGA_SHARE * MEGA_STORES)) \
             .otherwise(MEGA_STORES + 1 + F.floor((u_store - MEGA_SHARE) / (1 - MEGA_SHARE) * others))
    sales = spark.range(n).select(
        (d.cast("long") * F.lit(10 ** 10) + F.col("id")).alias("txn_id"),
        (F.lit(dt).cast("timestamp") + F.make_interval(secs=h("id", d, F.lit(seed), F.lit("ts"), mod=86400))
         ).alias("txn_ts"),
        F.least(store, F.lit(p.n_stores)).cast("int").alias("store_id"),
        F.least(1 + F.floor(F.lit(p.n_products) * F.pow(u_sku, SKU_SKEW_POWER)), F.lit(p.n_products))
         .cast("int").alias("product_id"),
        (1 + h("id", d, F.lit(seed), F.lit("qty"), mod=5)).cast("int").alias("qty"),
    )
    prices = gen_products(spark, p, seed, dt).select("product_id", "unit_price")
    return conform(sales.join(F.broadcast(prices), "product_id"), "pos_sales")


def gen_purchase_orders(spark: SparkSession, p: Profile, seed: int, dt: date) -> tuple[DataFrame, DataFrame]:
    d = _day_idx(dt)
    sup = gen_suppliers(spark, p, seed, dt).select("supplier_id", "lead_time_days")
    po = spark.range(p.pos_per_day).select(
        (d.cast("long") * F.lit(10 ** 6) + F.col("id")).alias("po_id"),
        (1 + h("id", d, F.lit(seed), F.lit("posup"), mod=p.n_suppliers)).cast("int").alias("supplier_id"),
        (1 + h("id", d, F.lit(seed), F.lit("powh"), mod=p.n_warehouses)).cast("int").alias("warehouse_id"),
        F.lit(dt).alias("order_date"),
    ).join(F.broadcast(sup), "supplier_id") \
     .withColumn("promised_date", F.date_add("order_date", F.col("lead_time_days")))
    lines = po.select("po_id", F.explode(F.sequence(F.lit(1), 1 + h("po_id", F.lit(seed), F.lit("nl"), mod=5)
                                                    .cast("int"))).alias("line"))
    # Distinct products within a PO: step through the catalogue by a fixed stride.
    lines = lines.select(
        (F.col("po_id") * 10 + F.col("line")).alias("po_line_id"),
        "po_id",
        (1 + F.pmod(h("po_id", F.lit(seed), F.lit("lp"), mod=p.n_products) + F.col("line") * 97,
                    F.lit(p.n_products))).cast("int").alias("product_id"),
        (10 + h("po_id", "line", F.lit(seed), F.lit("oq"), mod=491)).cast("int").alias("ordered_qty"),
    )
    return conform(po, "purchase_orders"), conform(lines, "po_lines")


def po_window(spark: SparkSession, p: Profile, seed: int, dt: date,
              days: int = PO_WINDOW_DAYS) -> tuple[DataFrame, DataFrame]:
    """POs ordered in [max(epoch, dt-days), dt]: the ones whose shipments can land on dt."""
    start = max(epoch(), dt - timedelta(days=days))
    pos, lines = [], []
    d = start
    while d <= dt:
        a, b = gen_purchase_orders(spark, p, seed, d)
        pos.append(a)
        lines.append(b)
        d += timedelta(days=1)
    return _union(pos), _union(lines)


def _union(dfs: list[DataFrame]) -> DataFrame:
    out = dfs[0]
    for df in dfs[1:]:
        out = out.unionByName(df)
    return out


def gen_shipments(spark: SparkSession, p: Profile, seed: int, dt: date,
                  purchase_orders: DataFrame, po_lines: DataFrame) -> DataFrame:
    """Shipment events that *land* in the dt file partition (some happened 1-3 days earlier)."""
    k = F.col("po_line_id")
    j = po_lines.join(purchase_orders, "po_id")
    delay = h(k, F.lit(seed), F.lit("delay"), mod=5) - 1                        # -1..+3 days vs promise
    delivered = F.greatest(F.date_add("promised_date", delay.cast("int")), F.date_add("order_date", 2))
    short = h(k, F.lit(seed), F.lit("short"), mod=100) < SHORT_PCT
    short_by = (1 + h(k, F.lit(seed), F.lit("sb"), mod=20)) / F.lit(100.0)
    delivered_qty = F.when(short, F.greatest(F.lit(1), F.floor(F.col("ordered_qty") * (1 - short_by)))) \
                     .otherwise(F.col("ordered_qty"))
    ev = j.select("po_line_id", "po_id", "product_id", "warehouse_id",
                  F.explode(F.array(
                      F.struct(F.lit("shipped").alias("event_type"), F.date_sub(delivered, 1).alias("event_date"),
                               F.col("ordered_qty").alias("qty")),
                      F.struct(F.lit("delivered").alias("event_type"), delivered.alias("event_date"),
                               delivered_qty.cast("int").alias("qty")))).alias("e")).select("*", "e.*").drop("e")
    late = h("po_line_id", "event_type", F.lit(seed), F.lit("late"), mod=100) < LATE_PCT
    lateness = F.when(late, 1 + h("po_line_id", "event_type", F.lit(seed), F.lit("ln"), mod=3)).otherwise(0)
    ev = ev.withColumn("landing_date", F.date_add("event_date", lateness.cast("int"))) \
           .filter(F.col("landing_date") == F.lit(dt))
    hour_secs = (6 * 3600 + h("po_line_id", "event_type", F.lit(seed), F.lit("hr"), mod=14 * 3600))
    ev = ev.select(F.concat_ws("-", "po_line_id", "event_type").alias("event_id"), "po_id", "product_id",
                   "warehouse_id", "event_type",
                   (F.col("event_date").cast("timestamp") + F.make_interval(secs=hour_secs)).alias("event_ts"), "qty")
    dups = ev.filter(h("event_id", F.lit(seed), F.lit("dup"), mod=100) < DUP_PCT) \
             .withColumn("event_ts", F.col("event_ts") + F.expr("interval 1 minute"))
    return conform(ev.unionByName(dups), "shipments")


def gen_inventory(spark: SparkSession, p: Profile, seed: int, dt: date) -> DataFrame:
    d = _day_idx(dt)
    grid = spark.range(1, p.n_warehouses + 1).select(F.col("id").cast("int").alias("warehouse_id")) \
        .crossJoin(spark.range(1, p.n_products + 1).select(F.col("id").cast("int").alias("product_id")))
    # Stockouts last a few days: zero on-hand is decided per 3-day block, ~5% of blocks.
    out = h("warehouse_id", "product_id", F.floor(d / 3), F.lit(seed), F.lit("so"), mod=20) == 0
    on_hand = F.when(out, 0).otherwise(20 + h("warehouse_id", "product_id", d, F.lit(seed), F.lit("oh"), mod=480))
    on_order = F.when(h("warehouse_id", "product_id", d, F.lit(seed), F.lit("oo"), mod=3) == 0,
                      h("warehouse_id", "product_id", d, F.lit(seed), F.lit("ooq"), mod=300)).otherwise(0)
    df = grid.select(F.lit(dt).alias("snapshot_date"), "warehouse_id", "product_id",
                     on_hand.cast("int").alias("on_hand"), on_order.cast("int").alias("on_order"))
    return conform(df, "inventory_snapshots")
