"""Dimension generators. Pure: (profile, seed, date) -> DataFrame, deterministic, no stored state.

Randomness comes from hashing (id, day, seed, salt) so any day can be regenerated independently.
"""
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from scm.config import Profile, pipeline_conf
from scm.schemas import SCHEMAS

CATEGORIES = ["grocery", "beverages", "household", "personal_care", "electronics", "apparel", "toys", "garden"]
REGIONS = ["north", "south", "east", "west", "central"]
COUNTRIES = ["US", "MX", "CN", "VN", "IN", "DE"]
HOLIDAYS = {(1, 1), (2, 14), (11, 27), (11, 28), (11, 29), (11, 30), (12, 24), (12, 25), (12, 26)}
CHANGE_EVERY = 50  # ~2% of rows change on any given day


def h(*cols, mod: int) -> Column:
    """Deterministic pseudo-random integer in [0, mod)."""
    return F.pmod(F.xxhash64(*cols), F.lit(mod))


def uniform(*cols) -> Column:
    """Deterministic pseudo-random double in [0, 1)."""
    return h(*cols, mod=1_000_000) / F.lit(1_000_000.0)


def epoch() -> date:
    v = pipeline_conf()["start_date"]
    return v if isinstance(v, date) else date.fromisoformat(str(v))


def conform(df: DataFrame, name: str) -> DataFrame:
    """Cast and reorder to the dataset's declared schema (incl. nullability)."""
    return df.to(SCHEMAS[name])


def _ids(spark: SparkSession, n: int, name: str) -> DataFrame:
    return spark.range(1, n + 1).select(F.col("id").cast("int").alias(name))


def _last_change(ids: DataFrame, key: str, seed: int, as_of: date, salt: str) -> DataFrame:
    """Latest day <= as_of on which `key` changed (the epoch always counts as a change)."""
    start = min(epoch(), as_of)
    days = ids.select(key, F.explode(F.sequence(F.lit(start), F.lit(as_of))).alias("day"))
    changed = days.filter((F.col("day") == F.lit(start)) |
                          (h(F.col(key), F.datediff("day", F.lit(start)), F.lit(seed), F.lit(salt),
                             mod=CHANGE_EVERY) == 0))
    return changed.groupBy(key).agg(F.max("day").alias("changed_on"))


def gen_suppliers(spark: SparkSession, p: Profile, seed: int, as_of: date) -> DataFrame:
    ids = _ids(spark, p.n_suppliers, "supplier_id")
    lc = _last_change(ids, "supplier_id", seed, as_of, "sup")
    df = ids.join(lc, "supplier_id").select(
        "supplier_id",
        F.concat(F.lit("Supplier "), F.col("supplier_id")).alias("name"),
        F.element_at(F.array(*map(F.lit, COUNTRIES)), (h("supplier_id", F.lit(seed), mod=len(COUNTRIES)) + 1).cast("int")
                     ).alias("country"),
        (F.lit(2) + h("supplier_id", "changed_on", F.lit(seed), F.lit("lt"), mod=20)).cast("int").alias("lead_time_days"),
        F.col("changed_on").cast("timestamp").alias("updated_at"),
    )
    return conform(df, "suppliers").orderBy("supplier_id")


def gen_products(spark: SparkSession, p: Profile, seed: int, as_of: date) -> DataFrame:
    ids = _ids(spark, p.n_products, "product_id")
    lc = _last_change(ids, "product_id", seed, as_of, "cost")
    cost = F.lit(1.0) + h("product_id", "changed_on", F.lit(seed), F.lit("c"), mod=20000) / F.lit(100.0)
    markup = F.lit(1.2) + h("product_id", F.lit(seed), F.lit("m"), mod=80) / F.lit(100.0)
    df = ids.join(lc, "product_id").select(
        "product_id",
        F.concat(F.lit("SKU-"), F.lpad(F.col("product_id").cast("string"), 6, "0")).alias("sku"),
        F.element_at(F.array(*map(F.lit, CATEGORIES)),
                     (h("product_id", F.lit(seed), F.lit("cat"), mod=len(CATEGORIES)) + 1).cast("int")).alias("category"),
        (F.lit(1) + h("product_id", F.lit(seed), F.lit("sup"), mod=p.n_suppliers)).alias("supplier_id"),
        cost.alias("unit_cost"),
        (cost * markup).alias("unit_price"),
        F.col("changed_on").cast("timestamp").alias("updated_at"),
    )
    return conform(df, "products").orderBy("product_id")


def warehouse_of_store(store_id: Column, n_warehouses: int) -> Column:
    return ((store_id - 1) % n_warehouses + 1).cast("int")


def gen_warehouses(spark: SparkSession, p: Profile) -> DataFrame:
    ids = _ids(spark, p.n_warehouses, "warehouse_id")
    df = ids.select("warehouse_id", F.element_at(F.array(*map(F.lit, REGIONS)),
                                                 ((F.col("warehouse_id") - 1) % len(REGIONS) + 1).cast("int")
                                                 ).alias("region"))
    return conform(df, "warehouses")


def gen_stores(spark: SparkSession, p: Profile, seed: int) -> DataFrame:
    stores = _ids(spark, p.n_stores, "store_id").withColumn(
        "warehouse_id", warehouse_of_store(F.col("store_id"), p.n_warehouses))
    wh = gen_warehouses(spark, p)
    df = stores.join(wh, "warehouse_id").select(
        "store_id", "region", "warehouse_id", (F.col("store_id") <= 3).alias("is_mega"))
    return conform(df, "stores").orderBy("store_id")


def gen_calendar(spark: SparkSession, start: date, days: int) -> DataFrame:
    d = spark.range(days).select(F.date_add(F.lit(start), F.col("id").cast("int")).alias("date"))
    is_holiday = F.lit(False)
    for m, day in HOLIDAYS:
        is_holiday = is_holiday | ((F.month("date") == m) & (F.dayofmonth("date") == day))
    df = d.select("date", F.dayofweek("date").alias("day_of_week"), is_holiday.alias("is_holiday"),
                  F.dayofweek("date").isin(1, 7).alias("is_weekend"))
    return conform(df, "calendar")


def gen_promotions(spark: SparkSession, p: Profile, seed: int, start: date, days: int) -> DataFrame:
    n = max(1, p.n_products // 50)
    base = spark.range(1, n + 1).select(F.col("id").cast("int").alias("promo_id"))
    df = base.select(
        "promo_id",
        (F.lit(1) + h("promo_id", F.lit(seed), F.lit("pp"), mod=p.n_products)).alias("product_id"),
        F.date_add(F.lit(start), h("promo_id", F.lit(seed), F.lit("ps"), mod=max(days, 1)).cast("int")).alias("start_date"),
        (F.lit(3) + h("promo_id", F.lit(seed), F.lit("pl"), mod=5)).cast("int").alias("len"),
        (F.lit(0.05) + h("promo_id", F.lit(seed), F.lit("pd"), mod=26) / F.lit(100.0)).alias("discount_pct"),
    ).withColumn("end_date", F.date_add("start_date", F.col("len") - 1))
    return conform(df, "promotions")
