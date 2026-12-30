"""Write one generated day to the three kinds of source: Postgres, MinIO (S3) and local files."""
from datetime import date, timedelta

from pyspark.sql import SparkSession

from scm.config import Profile
from scm.generate.dims import (HOLIDAYS, epoch, gen_calendar, gen_products, gen_promotions, gen_stores,
                               gen_suppliers, gen_warehouses)
from scm.generate.facts import gen_inventory, gen_pos_sales, gen_purchase_orders, gen_shipments, po_window
from scm.io.readers import path_exists, resolve_path
from scm.io.writers import jdbc_conn, write_jdbc

CALENDAR_DAYS = 400


def execute_sql(spark: SparkSession, sql: str) -> None:
    """Run a statement in Postgres through the JVM's JDBC driver (no extra Python dependency)."""
    c = jdbc_conn()
    jvm = spark.sparkContext._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", c["user"])
    props.setProperty("password", c["password"])
    conn = jvm.org.postgresql.Driver().connect(c["url"], props)
    try:
        conn.createStatement().execute(sql)
    finally:
        conn.close()


def _delete_day_pos(spark: SparkSession, dt: date) -> None:
    execute_sql(spark, f"""
        DO $$ BEGIN
          IF to_regclass('public.po_lines') IS NOT NULL THEN
            DELETE FROM po_lines WHERE po_id IN (SELECT po_id FROM purchase_orders WHERE order_date = '{dt}');
          END IF;
          IF to_regclass('public.purchase_orders') IS NOT NULL THEN
            DELETE FROM purchase_orders WHERE order_date = '{dt}';
          END IF;
        END $$;""")


def publish_day(spark: SparkSession, p: Profile, seed: int, dt: date, sources: dict) -> dict[str, int]:
    counts: dict[str, int] = {}

    def put(name, df):
        df = df.cache()
        counts[name] = df.count()
        return df

    # Postgres: current-state reference tables (the "OLTP system"), overwritten daily.
    write_jdbc(put("suppliers", gen_suppliers(spark, p, seed, dt)), "suppliers")
    write_jdbc(put("products", gen_products(spark, p, seed, dt)), "products")
    write_jdbc(put("stores", gen_stores(spark, p, seed)), "stores")
    write_jdbc(put("warehouses", gen_warehouses(spark, p)), "warehouses")

    # Postgres: the day's purchase orders, appended (delete-then-insert keeps reruns idempotent).
    po, lines = gen_purchase_orders(spark, p, seed, dt)
    _delete_day_pos(spark, dt)
    write_jdbc(put("purchase_orders", po), "purchase_orders", mode="append")
    write_jdbc(put("po_lines", lines), "po_lines", mode="append")

    # S3: point-of-sale transactions (Parquet) and shipment events (JSON lines), one folder per day.
    is_holiday = (dt.month, dt.day) in HOLIDAYS
    sales_path = f"{resolve_path(sources['pos_sales']['path'])}/dt={dt}"
    put("pos_sales", gen_pos_sales(spark, p, seed, dt, is_holiday)).write.mode("overwrite").parquet(sales_path)

    wpo, wlines = po_window(spark, p, seed, dt)
    ship_path = f"{resolve_path(sources['shipments']['path'])}/dt={dt}"
    put("shipments", gen_shipments(spark, p, seed, dt, wpo, wlines)).write.mode("overwrite") \
        .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss.SSS").json(ship_path)

    # Local: inventory snapshots as CSV, one small file per warehouse (the small-files problem, on purpose).
    inv_path = f"{resolve_path(sources['inventory_snapshots']['path'])}/dt={dt}"
    put("inventory_snapshots", gen_inventory(spark, p, seed, dt)).repartition(p.n_warehouses, "warehouse_id") \
        .write.mode("overwrite").option("header", "true").csv(inv_path)

    # Local reference data, written once.
    cal_path = resolve_path(sources["calendar"]["path"])
    if not path_exists(spark, cal_path):
        gen_calendar(spark, epoch() - timedelta(days=35), CALENDAR_DAYS).coalesce(1) \
            .write.option("header", "true").csv(cal_path)
    promo_path = resolve_path(sources["promotions"]["path"])
    if not path_exists(spark, promo_path):
        gen_promotions(spark, p, seed, epoch(), p.days).coalesce(1).write.json(promo_path)

    spark.catalog.clearCache()
    return counts
