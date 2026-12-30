# Retail Supply Chain Spark Playground Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A local PySpark learning playground. It generates skewed retail supply chain data into MinIO (S3), Postgres and local files, then runs it through Delta bronze/silver/gold layers to produce supply chain KPIs, and ships 8 performance-tuning labs.

**Architecture:** PySpark runs on the host in `local[*]`. MinIO and Postgres run in Docker Compose. Generator, layers and KPIs are pure functions from DataFrames to DataFrames, unit-tested with a local SparkSession. Thin I/O modules read and write the real sources, and a `scm` Typer CLI ties them together. Every write for a given date is idempotent: `replaceWhere dt=D`, or a MERGE on business keys.

**Tech Stack:** Python 3.11 (uv), PySpark 4.0.x, delta-spark 4.0.x, hadoop-aws matching Spark's Hadoop (3.4.x), PostgreSQL JDBC 42.7.x, PyYAML, Typer, pytest, chispa, Docker Compose (MinIO, Postgres 16).

**Spec:** `docs/superpowers/specs/2026-12-30-retail-supply-chain-playground-design.md`

## Global Constraints

- Python 3.11 via `uv` (install with `brew install uv`; system Python 3.9 must not be used).
- PySpark 4.0.x + matching delta-spark. If Task 1's smoke test cannot get S3A + Delta working, fall back to PySpark 3.5.x + Delta 3.2 and record the fallback in the README.
- Spark runs in `local[*]`. MinIO at `http://localhost:9000` (console `:9001`), buckets `raw` and `lake`. Postgres 16 at `localhost:5432`, db `scm`.
- Lake layout: `s3a://lake/{bronze,silver,gold}/<table>`, all Delta. Raw: `s3a://raw/pos_sales/dt=YYYY-MM-DD/` (Parquet), `s3a://raw/shipments/dt=YYYY-MM-DD/` (JSON lines). Local: `data/landing/inventory/dt=…/warehouse_id=…/` (CSV), `data/landing/reference/` (calendar CSV, promotions JSON).
- Explicit schemas everywhere; never `inferSchema`.
- Profiles: `tiny` (~50 MB, tests), `medium` (~5 GB, default), `large` (~20 GB).
- Fixed generator seed (default `42`); the same seed and date give identical output.
- Code stays plain DataFrame API, with no framework hiding Spark (spec anti-goal).
- Every `scm run --date D` is idempotent: rerunning the same date produces the same table contents.
- Integration tests are marked `@pytest.mark.integration` and skipped with the message `"MinIO/Postgres not reachable — run 'make up'"` when the services are down.

## Review Focus

1. **Gaps in daily data** (a SKU with no sales on some days): rolling 7/28-day averages must count calendar days, not rows. Pinned by `test_rolling_avg_uses_calendar_days_not_rows` (Task 7).
2. **Zero demand:** days of cover must be `null` and flagged `no_demand`, never infinity or a divide error. Pinned by `test_days_of_cover_zero_demand_is_null` (Task 7).
3. **Rerunning a date:** no duplicate rows in bronze, silver or gold. Pinned by `test_ingest_rerun_is_idempotent` (Task 5), `test_scd2_rerun_same_day_no_new_rows` (Task 6), `test_run_day_twice_same_counts` (Task 9).
4. **Running a date that was never generated:** the CLI must exit 1 with `No source data for <source> on <date> at <path>`, not a stack trace. Pinned by `test_run_missing_date_clear_error` (Task 9).
5. **Docker not up:** the CLI must fail fast with `Cannot reach MinIO at <endpoint> — run 'make up'`. Pinned by `test_preflight_unreachable_message` (Task 1).

---

## File Structure

```
docker-compose.yml  Makefile  pyproject.toml  .env.example  README.md
conf/spark.yaml              # spark + s3a + delta + jars, ${ENV:-default} interpolation
conf/sources.yaml            # one entry per source: type, path/table, format, schema name, jdbc options
conf/pipeline.yaml           # profiles, thresholds (cover_days, z, review_days, lookback_days)
src/scm/config.py            # load_yaml, Profile dataclass
src/scm/session.py           # build_spark, preflight
src/scm/schemas.py           # all StructTypes
src/scm/io/readers.py        # read_source + jdbc_options
src/scm/io/writers.py        # write_delta, merge_delta, write_jdbc
src/scm/generate/dims.py     # suppliers, products, stores, warehouses, calendar, promotions
src/scm/generate/facts.py    # pos_sales, shipments, inventory, purchase_orders, po_lines
src/scm/generate/publish.py  # writes generated frames to MinIO/Postgres/local
src/scm/quality.py           # Rule, apply_expectations
src/scm/bronze/ingest.py
src/scm/silver/scd2.py  src/scm/silver/conform.py
src/scm/gold/demand.py  src/scm/gold/inventory.py  src/scm/gold/supplier.py  src/scm/gold/reorder.py
src/scm/pipeline.py  src/scm/cli.py
labs/_harness.py  labs/01_broadcast_join.py … labs/08_window_spill.py  labs/README.md
tests/conftest.py  tests/unit/…  tests/integration/…
```

---

### Task 1: Project skeleton, infrastructure, SparkSession

**Files:**
- Create: `pyproject.toml`, `docker-compose.yml`, `Makefile`, `.env.example`, `.gitignore`, `conf/spark.yaml`, `src/scm/__init__.py`, `src/scm/config.py`, `src/scm/session.py`, `tests/conftest.py`
- Test: `tests/unit/test_config.py`, `tests/unit/test_session.py`, `tests/integration/test_smoke.py`

**Interfaces:**
- Produces:
  - `load_yaml(path: str | Path) -> dict`, which replaces `${VAR}` / `${VAR:-default}` from `os.environ` in string values.
  - `build_spark(app_name: str = "scm", overrides: dict[str, str] | None = None, use_s3: bool = True) -> SparkSession`, which applies `conf/spark.yaml` and then `overrides`, and configures the Delta extensions plus `spark.jars.packages` (delta, hadoop-aws, postgresql). With `use_s3=False` it omits the S3A settings (for unit tests).
  - `preflight(endpoint: str, pg_host: str, pg_port: int, timeout: float = 2.0) -> None`, which opens TCP sockets and raises `ServiceUnavailable("Cannot reach MinIO at <endpoint> — run 'make up'")` (Postgres: `"Cannot reach Postgres at <host>:<port> — run 'make up'"`).
  - Fixtures in `tests/conftest.py`: `spark` (session-scoped, `local[2]`, `spark.sql.shuffle.partitions=4`, `use_s3=False`, Delta enabled, warehouse in tmp) and `services_up` (skips the integration test if `preflight` raises).

- [ ] **Step 1:** Run `brew install uv && uv init --python 3.11 --package --name scm .`. Add dependencies: `uv add pyspark==4.0.* delta-spark==4.0.* pyyaml typer` and `uv add --dev pytest chispa`. Register the `integration` marker and `pythonpath=src` in `pyproject.toml`. Add the console script `scm = "scm.cli:app"`.
- [ ] **Step 2:** Write `docker-compose.yml` with services `minio` (ports 9000/9001, creds from `.env`), `minio-init` (`mc mb -p local/raw local/lake`) and `postgres:16` (db `scm`, healthcheck `pg_isready`). Add Makefile targets: `up` (compose up -d --wait), `down`, `test` (`uv run pytest -m "not integration"`), `test-all`, `seed`, `run`, `backfill`, `lab`. Each target forwards `PROFILE`, `DATE`, `FROM`, `TO` and `N` to the CLI.
- [ ] **Step 3: Write failing tests**

```python
# tests/unit/test_config.py
def test_env_interpolation_with_default(tmp_path, monkeypatch):
    monkeypatch.delenv("X_EP", raising=False)
    p = tmp_path / "c.yaml"; p.write_text("ep: ${X_EP:-http://localhost:9000}\n")
    assert load_yaml(p) == {"ep": "http://localhost:9000"}
    monkeypatch.setenv("X_EP", "http://m:9000")
    assert load_yaml(p)["ep"] == "http://m:9000"

# tests/unit/test_session.py
def test_delta_roundtrip_local(spark, tmp_path):
    spark.range(3).write.format("delta").save(str(tmp_path / "t"))
    assert spark.read.format("delta").load(str(tmp_path / "t")).count() == 3

def test_preflight_unreachable_message():
    with pytest.raises(ServiceUnavailable, match=r"Cannot reach MinIO at http://127.0.0.1:1 — run 'make up'"):
        preflight("http://127.0.0.1:1", "127.0.0.1", 1, timeout=0.2)

# tests/integration/test_smoke.py
@pytest.mark.integration
def test_s3_delta_and_jdbc(services_up):
    s = build_spark("smoke")
    s.range(5).write.format("delta").mode("overwrite").save("s3a://lake/_smoke")
    assert s.read.format("delta").load("s3a://lake/_smoke").count() == 5
    assert read_jdbc_query(s, "select 1 as x").collect()[0].x == 1  # helper local to the test, uses conf/sources.yaml jdbc url
```

- [ ] **Step 4:** Run `uv run pytest tests/unit -v`. Expected: FAIL (ImportError).
- [ ] **Step 5:** Implement `config.py`, `session.py` and the fixtures. Pin exact jar coordinates in `conf/spark.yaml`, chosen to match the installed PySpark's Hadoop version (check with `spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion()`). S3A settings: `fs.s3a.endpoint`, `path.style.access=true`, `connection.ssl.enabled=false`, and the credentials from `.env`.
- [ ] **Step 6:** Run `uv run pytest tests/unit -v`. Expected: PASS. Then run `make up && uv run pytest -m integration tests/integration/test_smoke.py -v`. Expected: PASS. If the S3A/Delta jars conflict, apply the Global Constraints fallback.
- [ ] **Step 7:** Commit with `git commit -m "scaffold project, docker infra, spark session"`.

---

### Task 2: Schemas and I/O layer

**Files:**
- Create: `src/scm/schemas.py`, `src/scm/io/__init__.py`, `src/scm/io/readers.py`, `src/scm/io/writers.py`, `conf/sources.yaml`
- Test: `tests/unit/test_readers.py`, `tests/unit/test_writers.py`

**Interfaces:**
- Produces:
  - `schemas.SCHEMAS: dict[str, StructType]`, with these keys and columns (later tasks rely on these names):
    - `suppliers`: supplier_id int, name str, country str, lead_time_days int, updated_at timestamp
    - `products`: product_id int, sku str, category str, supplier_id int, unit_cost decimal(10,2), unit_price decimal(10,2), updated_at timestamp
    - `stores`: store_id int, region str, warehouse_id int, is_mega bool
    - `warehouses`: warehouse_id int, region str
    - `purchase_orders`: po_id bigint, supplier_id int, warehouse_id int, order_date date, promised_date date
    - `po_lines`: po_line_id bigint, po_id bigint, product_id int, ordered_qty int
    - `pos_sales`: txn_id bigint, txn_ts timestamp, store_id int, product_id int, qty int, unit_price decimal(10,2) (partition column `dt` derived from the path)
    - `shipments`: event_id str, po_id bigint, product_id int, warehouse_id int, event_type str (`shipped`|`delivered`), event_ts timestamp, qty int
    - `inventory_snapshots`: snapshot_date date, warehouse_id int, product_id int, on_hand int, on_order int
    - `calendar`: date date, day_of_week int, is_holiday bool, is_weekend bool
    - `promotions`: promo_id int, product_id int, start_date date, end_date date, discount_pct double
  - `read_source(spark, name: str, dt: date | None = None, sources: dict | None = None) -> DataFrame`, which dispatches on `sources[name]["type"]` ∈ `{"s3", "local", "jdbc"}`. For file sources with `dt`, it reads only `<base>/dt=<dt>/` and adds a `dt` column. It raises `SourceMissing(name, dt, path)` when the path does not exist. CSV/JSON use `mode=PERMISSIVE` with `columnNameOfCorruptRecord=_corrupt_record`; that column is appended to the schema.
  - `jdbc_options(cfg: dict) -> dict[str, str]`: url/user/password/dbtable or query, plus `partitionColumn`, `lowerBound`, `upperBound`, `numPartitions` and `fetchsize` when they are present in the config.
  - `write_delta(df, path: str, partition_by: list[str] | None = None, replace_where: str | None = None, mode: str = "overwrite") -> None`
  - `merge_delta(spark, df, path: str, keys: list[str]) -> None`, which creates the table if it is missing, otherwise does `whenMatchedUpdateAll().whenNotMatchedInsertAll()`.
  - `write_jdbc(df, table: str, mode: str = "overwrite") -> None`

- [ ] **Step 1: Write failing tests**

```python
def test_jdbc_options_partitioned():
    o = jdbc_options({"url": "jdbc:postgresql://h/scm", "table": "po_lines", "user": "u", "password": "p",
                      "partition_column": "po_line_id", "lower_bound": 1, "upper_bound": 1000,
                      "num_partitions": 8, "fetchsize": 10000})
    assert o["partitionColumn"] == "po_line_id" and o["numPartitions"] == "8" and o["fetchsize"] == "10000"
    assert o["dbtable"] == "po_lines"

def test_local_csv_explicit_schema_and_corrupt(spark, tmp_path):
    d = tmp_path / "inv" / "dt=2026-01-01"; d.mkdir(parents=True)
    (d / "a.csv").write_text("snapshot_date,warehouse_id,product_id,on_hand,on_order\n2026-01-01,1,1,5,0\n2026-01-01,x,1,5,0\n")
    src = {"inventory_snapshots": {"type": "local", "format": "csv", "path": str(tmp_path / "inv"), "schema": "inventory_snapshots"}}
    df = read_source(spark, "inventory_snapshots", date(2026, 1, 1), src)
    assert df.count() == 2 and df.filter("_corrupt_record is not null").count() == 1
    assert "dt" in df.columns

def test_missing_partition_raises(spark, tmp_path):
    src = {"pos_sales": {"type": "local", "format": "parquet", "path": str(tmp_path), "schema": "pos_sales"}}
    with pytest.raises(SourceMissing, match="pos_sales.*2026-01-09"):
        read_source(spark, "pos_sales", date(2026, 1, 9), src)

def test_merge_delta_upsert_idempotent(spark, tmp_path):
    p = str(tmp_path / "t")
    merge_delta(spark, spark.createDataFrame([(1, "a"), (2, "b")], "k int, v string"), p, ["k"])
    upd = spark.createDataFrame([(2, "B"), (3, "c")], "k int, v string")
    merge_delta(spark, upd, p, ["k"]); merge_delta(spark, upd, p, ["k"])
    assert sorted(map(tuple, spark.read.format("delta").load(p).collect())) == [(1, "a"), (2, "B"), (3, "c")]
```

- [ ] **Step 2:** Run `uv run pytest tests/unit/test_readers.py tests/unit/test_writers.py -v`. Expected: FAIL.
- [ ] **Step 3:** Implement the code. Path existence is checked through Hadoop `FileSystem` (`spark._jvm.org.apache.hadoop.fs.Path(...).getFileSystem(...)`), so the same check works for `s3a://` and local paths. Write `conf/sources.yaml` with one entry per dataset in the schema list. JDBC entries take url and credentials from `${PG_*}`. `po_lines` and `purchase_orders` get partition settings whose bounds are filled at read time from `select min(id), max(id)`. Record this choice in a comment.
- [ ] **Step 4:** Run the tests. Expected: PASS.
- [ ] **Step 5:** Commit with `git commit -m "schemas and source/sink io layer"`.

---

### Task 3: Profiles and dimension generators

**Files:**
- Create: `conf/pipeline.yaml`, `src/scm/generate/__init__.py`, `src/scm/generate/dims.py`
- Modify: `src/scm/config.py` (add `Profile`, `load_profile`)
- Test: `tests/unit/test_generate_dims.py`

**Interfaces:**
- Produces:
  - `Profile` (frozen dataclass): `name, n_products, n_stores, n_suppliers, n_warehouses, sales_per_day, pos_per_day, days`. Values in `conf/pipeline.yaml`:
    - tiny: 500, 20, 30, 3, 20_000, 200, 14
    - medium: 20_000, 500, 400, 10, 2_000_000, 20_000, 60
    - large: 50_000, 1_000, 1_000, 20, 5_000_000, 50_000, 90
  - `load_profile(name: str) -> Profile`
  - `pipeline.yaml` also holds `thresholds: {cover_days: 7, z: 1.65, review_days: 7, lookback_days: 3}` and `seed: 42`, `start_date: 2026-01-01`.
  - In `dims.py`, each function returns a DataFrame matching `SCHEMAS[name]`:
    - `gen_suppliers(spark, p: Profile, seed: int, as_of: date)`
    - `gen_products(spark, p, seed, as_of)`
    - `gen_stores(spark, p, seed)`
    - `gen_warehouses(spark, p)`
    - `gen_calendar(spark, start: date, days: int)`
    - `gen_promotions(spark, p, seed, start, days)`
  - Rules:
    - Store ids 1–3 have `is_mega = true`.
    - Store → warehouse is `(store_id - 1) % n_warehouses + 1`.
    - Calendar holidays are fixed: Jan 1, Feb 14, Nov 27–30, Dec 24–26.
    - **Slowly changing attributes:** on each `as_of` day, a deterministic ~2% of suppliers (`hash(supplier_id, as_of, seed) % 50 == 0`) get a new `lead_time_days` in 2–21, and ~2% of products get a new `unit_cost`, with `updated_at = as_of`. Attributes on any other day equal the previous value. Implement this by deriving the value from the most recent "change day" ≤ as_of, computed deterministically, so that no stored state is needed.

- [ ] **Step 1: Write failing tests**

```python
def test_deterministic(spark):
    p = load_profile("tiny")
    a = gen_products(spark, p, 42, date(2026, 1, 5)).collect()
    assert a == gen_products(spark, p, 42, date(2026, 1, 5)).collect() and len(a) == 500

def test_supplier_changes_about_two_percent(spark):
    p = load_profile("medium")  # 400 suppliers
    d1 = gen_suppliers(spark, p, 42, date(2026, 1, 5)); d2 = gen_suppliers(spark, p, 42, date(2026, 1, 6))
    changed = d1.alias("a").join(d2.alias("b"), "supplier_id").filter("a.lead_time_days != b.lead_time_days").count()
    assert 1 <= changed <= 20

def test_mega_stores_and_warehouse_mapping(spark):
    s = gen_stores(spark, load_profile("tiny"), 42)
    assert [r.store_id for r in s.filter("is_mega").collect()] == [1, 2, 3]
    assert s.filter("store_id = 4").first().warehouse_id == 1

def test_calendar_holidays(spark):
    c = gen_calendar(spark, date(2026, 1, 1), 3)
    assert [r.is_holiday for r in c.orderBy("date").collect()] == [True, False, False]
```

- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3:** Implement the generators using `spark.range` with `F.hash`/`F.xxhash64` seeded expressions. No Python UDFs.
- [ ] **Step 4:** Run the tests. Expected: PASS.
- [ ] **Step 5:** Commit with `git commit -m "profiles and dimension generators"`.

---

### Task 4: Fact generators, publishing, `scm generate`

**Files:**
- Create: `src/scm/generate/facts.py`, `src/scm/generate/publish.py`, `src/scm/cli.py` (with the `generate` command only)
- Test: `tests/unit/test_generate_facts.py`, `tests/integration/test_generate.py`

**Interfaces:**
- Consumes: the Task 3 generators, the Task 2 `write_jdbc` and `SCHEMAS`.
- Produces:
  - `gen_pos_sales(spark, p, seed, dt: date, is_holiday: bool) -> DataFrame`:
    - Row count is `sales_per_day × (3 if is_holiday else 1)`.
    - **SKU skew:** `product_id = 1 + floor(n_products * pow(u, 4))`, where `u` is uniform in [0,1).
    - **Store skew:** 30% of rows go to stores 1–3; the rest are uniform over stores 4..n.
    - `txn_id` is unique across days: `days_since_epoch * 10**10 + row_id`.
  - `gen_shipments(spark, p, seed, dt, purchase_orders: DataFrame, po_lines: DataFrame) -> DataFrame`, which produces the events that *land* in file partition `dt`:
    - 10% have `event_ts` 1–3 days before `dt` (late).
    - 1% are exact duplicates of another row (same `event_id`) with `event_ts` + 1 minute.
    - `delivered` events have qty ≤ ordered_qty, and 5% are short by 1–20%.
  - `gen_inventory(spark, p, seed, dt) -> DataFrame`: one row per warehouse × product.
  - `gen_purchase_orders(spark, p, seed, dt) -> tuple[DataFrame, DataFrame]`: `pos_per_day` POs with 1–5 lines each, `promised_date = order_date + supplier lead_time_days`.
  - `publish_day(spark, p, seed, dt, sources: dict) -> dict[str, int]`, which writes all datasets for `dt` and returns row counts per dataset:
    - Dimensions are overwritten in Postgres.
    - POs and lines are appended to Postgres; deleting any existing `order_date = dt` rows first keeps this idempotent.
    - pos_sales go to `s3a://raw/pos_sales/dt=…` as Parquet.
    - shipments go to `s3a://raw/shipments/dt=…` as JSON.
    - inventory is written as CSV partitioned by warehouse_id, with `repartition("warehouse_id")`, producing many small files on purpose.
    - calendar and promotions are written locally when missing.
  - CLI: `scm generate --profile tiny --start 2026-01-01 --days N` (backfills N days) and `scm generate --profile tiny --emit-day 2026-01-15` (one day). Both print the count table.

- [ ] **Step 1: Write failing tests**

```python
def test_sku_skew_top1pct_share(spark):
    df = gen_pos_sales(spark, load_profile("tiny"), 42, date(2026, 1, 5), False)
    top = df.groupBy("product_id").count().orderBy(F.desc("count")).limit(5)  # 1% of 500
    assert top.agg(F.sum("count")).first()[0] / df.count() >= 0.25

def test_mega_store_share(spark):
    df = gen_pos_sales(spark, load_profile("tiny"), 42, date(2026, 1, 5), False)
    assert 0.27 <= df.filter("store_id <= 3").count() / df.count() <= 0.33

def test_holiday_triples_rows(spark):
    p = load_profile("tiny")
    assert gen_pos_sales(spark, p, 42, date(2026, 1, 1), True).count() == 3 * p.sales_per_day

def test_shipments_late_and_duplicates(spark):
    p = load_profile("tiny"); po, lines = gen_purchase_orders(spark, p, 42, date(2026, 1, 2))
    s = gen_shipments(spark, p, 42, date(2026, 1, 5), po, lines)
    lag = s.select(F.datediff(F.lit("2026-01-05"), F.to_date("event_ts")).alias("lag"))
    assert lag.agg(F.max("lag")).first()[0] <= 3 and lag.filter("lag >= 1").count() > 0
    assert s.count() > s.select("event_id").distinct().count()
```

- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3:** Implement `facts.py`, `publish.py` and the `generate` command.
- [ ] **Step 4:** Run the unit tests. Expected: PASS. Then run the integration test `test_publish_day_tiny` (services_up), which runs `publish_day` for 2026-01-01 and asserts every count > 0 and that `read_source(spark, "pos_sales", date(2026,1,1))` equals the reported count.
- [ ] **Step 5:** Commit with `git commit -m "fact generators, publishing, scm generate"`.

---

### Task 5: Data quality and bronze ingestion

**Files:**
- Create: `src/scm/quality.py`, `src/scm/bronze/__init__.py`, `src/scm/bronze/ingest.py`
- Test: `tests/unit/test_quality.py`, `tests/unit/test_bronze.py`

**Interfaces:**
- Produces:
  - `Rule(name: str, expr: str)` (dataclass); `expr` is a SQL boolean that is true for good rows.
  - `apply_expectations(df, rules: list[Rule]) -> tuple[DataFrame, DataFrame]` returns `(good, bad)`. `bad` has the extra column `_failed_rules: array<string>`. A row with a non-null `_corrupt_record` (if that column exists) always goes to `bad` with rule `parse_error`. `good` drops `_corrupt_record`.
  - `RULES: dict[str, list[Rule]]` per source, at minimum:
    - pos_sales: `qty > 0`, `product_id is not null`
    - shipments: `event_id is not null`, `event_type in ('shipped','delivered')`
    - inventory: `on_hand >= 0`
  - `ingest(spark, name: str, dt: date, sources: dict, lake: str = "s3a://lake") -> dict[str, int]`:
    - Reads via `read_source`.
    - Adds `_ingest_ts`, `_source` (= name) and `_file` (`F.col("_metadata.file_path")` for file sources, `"jdbc:<table>"` for JDBC).
    - Writes good rows to `{lake}/bronze/{name}` and bad rows to `{lake}/bronze/_quarantine/{name}`, both partitioned by `dt` with `replaceWhere "dt = '<dt>'"`.
    - JDBC sources are snapshotted with `dt` = the run date.
    - Returns `{"rows": n_good, "quarantined": n_bad}`.

- [ ] **Step 1: Write failing tests**

```python
def test_bad_rows_quarantined(spark):
    df = spark.createDataFrame([(1, 2), (0, 3)], "qty int, product_id int")
    good, bad = apply_expectations(df, [Rule("qty_pos", "qty > 0")])
    assert good.count() == 1 and bad.first()._failed_rules == ["qty_pos"]

def test_ingest_rerun_is_idempotent(spark, tmp_path):   # local csv inventory fixture with 1 corrupt row
    src = make_inventory_fixture(tmp_path)              # helper in tests/unit/conftest.py
    r1 = ingest(spark, "inventory_snapshots", date(2026, 1, 1), src, lake=str(tmp_path / "lake"))
    r2 = ingest(spark, "inventory_snapshots", date(2026, 1, 1), src, lake=str(tmp_path / "lake"))
    assert r1 == r2 == {"rows": 2, "quarantined": 1}
    assert spark.read.format("delta").load(str(tmp_path / "lake/bronze/inventory_snapshots")).count() == 2
    assert {"_ingest_ts", "_source", "_file", "dt"} <= set(spark.read.format("delta").load(str(tmp_path / "lake/bronze/inventory_snapshots")).columns)
```

- [ ] **Step 2:** Run the tests. Expected: FAIL. **Step 3:** Implement the code. **Step 4:** Run the tests. Expected: PASS.
- [ ] **Step 5:** Commit with `git commit -m "quality rules and bronze ingestion"`.

---

### Task 6: Silver layer — SCD2, dedupe, conforming

**Files:**
- Create: `src/scm/silver/__init__.py`, `src/scm/silver/scd2.py`, `src/scm/silver/conform.py`
- Test: `tests/unit/test_scd2.py`, `tests/unit/test_conform.py`

**Interfaces:**
- Produces:
  - `scd2_merge(spark, updates: DataFrame, path: str, key: str, tracked: list[str], effective_date: date) -> None`:
    - Target columns are the updates' columns plus `valid_from date, valid_to date (null = open), is_current bool, row_hash string`.
    - A changed hash closes the current row (`valid_to = effective_date - 1`, `is_current = false`) and inserts a new current row.
    - A new key is inserted as current.
    - An unchanged hash does nothing.
    - Implement with a single Delta MERGE using the standard "staged updates with null merge key" pattern. Using two passes instead would break idempotency.
  - `dedupe_latest(df, key: str, order_col: str) -> DataFrame` keeps 1 row per key, the one with the highest `order_col`, using `row_number` over a window.
  - `build_silver(spark, dt: date, lake: str, lookback_days: int) -> dict[str, int]`, which writes:
    - `silver/suppliers` and `silver/product_cost` (SCD2; product_cost = product_id, unit_cost, unit_price, supplier_id; tracked = unit_cost and unit_price for product_cost, lead_time_days for suppliers)
    - `silver/products`, `silver/stores`, `silver/warehouses` (current snapshot, overwrite)
    - `silver/pos_sales`, partitioned by dt, with `replaceWhere`, and `amount = qty * unit_price`
    - `silver/shipments`: dedupe the bronze rows from landing dts [dt-lookback, dt], then `merge_delta` on `event_id`, adding `event_date = to_date(event_ts)`
    - `silver/inventory`, partitioned by dt with replaceWhere
    - `silver/purchase_orders` and `silver/po_lines`, via `merge_delta` on their ids

- [ ] **Step 1: Write failing tests**

```python
def test_scd2_change_closes_and_opens(spark, tmp_path):
    p = str(tmp_path / "sup")
    scd2_merge(spark, sup_df(spark, [(1, 5), (2, 7)]), p, "supplier_id", ["lead_time_days"], date(2026, 1, 1))
    scd2_merge(spark, sup_df(spark, [(1, 9), (2, 7)]), p, "supplier_id", ["lead_time_days"], date(2026, 1, 5))
    rows = {(r.supplier_id, r.lead_time_days, str(r.valid_to), r.is_current) for r in spark.read.format("delta").load(p).collect()}
    assert rows == {(1, 5, "2026-01-04", False), (1, 9, "None", True), (2, 7, "None", True)}

def test_scd2_rerun_same_day_no_new_rows(spark, tmp_path):
    p = str(tmp_path / "sup"); u = sup_df(spark, [(1, 9)])
    scd2_merge(spark, u, p, "supplier_id", ["lead_time_days"], date(2026, 1, 5))
    scd2_merge(spark, u, p, "supplier_id", ["lead_time_days"], date(2026, 1, 5))
    assert spark.read.format("delta").load(p).count() == 1

def test_dedupe_latest(spark):
    df = spark.createDataFrame([("e1", 1), ("e1", 2), ("e2", 1)], "event_id string, v int")
    assert sorted(map(tuple, dedupe_latest(df, "event_id", "v").collect())) == [("e1", 2), ("e2", 1)]

def test_late_shipment_updates_silver(spark, tmp_path):
    # bronze shipments for dt=01-05 containing event e9 with event_ts 01-03; silver already has events from 01-03 run
    lake = seed_bronze_shipments(spark, tmp_path)   # helper
    build_silver_shipments(spark, date(2026, 1, 5), lake, 3)   # internal fn exposed for test
    s = spark.read.format("delta").load(f"{lake}/silver/shipments")
    assert s.filter("event_id = 'e9' and event_date = '2026-01-03'").count() == 1
```

- [ ] **Step 2:** Run the tests. Expected: FAIL. **Step 3:** Implement the code; expose `build_silver_shipments(spark, dt, lake, lookback_days)` for the test. **Step 4:** Run the tests. Expected: PASS.
- [ ] **Step 5:** Commit with `git commit -m "silver layer: scd2, dedupe, conform"`.

---

### Task 7: Gold — demand, inventory cover, stockouts

**Files:**
- Create: `src/scm/gold/__init__.py`, `src/scm/gold/demand.py`, `src/scm/gold/inventory.py`
- Test: `tests/unit/test_gold_demand.py`, `tests/unit/test_gold_inventory.py`

**Interfaces:**
- Consumes: silver `pos_sales` (dt, store_id, product_id, qty), `stores` (store_id, warehouse_id), `inventory` (dt, warehouse_id, product_id, on_hand, on_order).
- Produces (pure functions, DataFrame in, DataFrame out):
  - `daily_demand(sales, stores) -> DataFrame` with columns `dt, warehouse_id, product_id, units, avg_7d, avg_28d, std_28d, wow_change`:
    - Demand is aggregated to warehouse × product, the grain of inventory.
    - **Rolling windows count calendar days:** order by `day_idx = datediff(dt, '1970-01-01')` with `rangeBetween(-6, 0)` / `(-27, 0)`. The averages divide the summed units by the window length in days (7 or 28), so days with no sales count as zero.
    - `wow_change = units / units of the same weekday the week before (lag over a range) - 1`, or null.
  - `inventory_cover(inventory, demand, threshold_days: int) -> DataFrame` with columns `dt, warehouse_id, product_id, on_hand, avg_28d, days_of_cover, status`:
    - `days_of_cover = on_hand / avg_28d`, or null when avg_28d = 0.
    - `status` ∈ `{"no_demand", "low", "ok"}`, where `low` means `days_of_cover < threshold_days`.
  - `stockout_events(inventory, demand) -> DataFrame` with columns `warehouse_id, product_id, start_dt, end_dt, days, lost_units_est`:
    - A stockout day is `on_hand = 0 and avg_28d > 0`.
    - Group consecutive stockout days using gaps-and-islands: `grp = day_idx - row_number()` over stockout days.
    - `lost_units_est = sum(avg_28d)` over the run.

- [ ] **Step 1: Write failing tests**

```python
def test_rolling_avg_uses_calendar_days_not_rows(spark):
    # sales only on 01-01 (7 units) and 01-07 (7 units); 5 empty days between
    d = daily_demand(sales_df(spark, [("2026-01-01", 7), ("2026-01-07", 7)]), stores_df(spark))
    assert d.filter("dt = '2026-01-07'").first().avg_7d == pytest.approx(2.0)

def test_days_of_cover_zero_demand_is_null(spark):
    c = inventory_cover(inv_df(spark, on_hand=10), demand_df(spark, avg_28d=0.0), 7).first()
    assert c.days_of_cover is None and c.status == "no_demand"

def test_low_cover_flag(spark):
    c = inventory_cover(inv_df(spark, on_hand=10), demand_df(spark, avg_28d=2.0), 7).first()
    assert c.days_of_cover == 5.0 and c.status == "low"

def test_stockout_islands(spark):
    # on_hand by day: 5,0,0,3,0 with avg_28d=1.0 every day
    ev = stockout_events(inv_series(spark, [5, 0, 0, 3, 0]), demand_const(spark, 1.0)).orderBy("start_dt").collect()
    assert [(str(e.start_dt), e.days, e.lost_units_est) for e in ev] == [("2026-01-02", 2, 2.0), ("2026-01-05", 1, 1.0)]
```

- [ ] **Step 2:** Run the tests. Expected: FAIL. **Step 3:** Implement the code. **Step 4:** Run the tests. Expected: PASS.
- [ ] **Step 5:** Commit with `git commit -m "gold: demand, inventory cover, stockouts"`.

---

### Task 8: Gold — supplier performance, reorder recommendations

**Files:**
- Create: `src/scm/gold/supplier.py`, `src/scm/gold/reorder.py`
- Test: `tests/unit/test_gold_supplier.py`, `tests/unit/test_gold_reorder.py`

**Interfaces:**
- Consumes: silver `purchase_orders`, `po_lines`, `shipments`, `product_cost` (current rows), `suppliers` (current rows); `daily_demand` and `inventory` from Task 7.
- Produces:
  - `supplier_performance(pos, lines, shipments, products, as_of: date, window_days: int = 30) -> DataFrame` with columns `as_of, supplier_id, category, lead_time_p50, lead_time_p90, otif_pct, rank_in_category`:
    - Only POs with `order_date` in `(as_of - window_days, as_of]` count.
    - Lead time = first `delivered` event_date − order_date, per PO line.
    - **On time in full** means delivered on or before promised_date and delivered qty ≥ ordered_qty.
    - Percentiles use `percentile_approx`.
    - `rank_in_category = dense_rank()` over category, ordered by `otif_pct desc`.
  - `reorder_recommendations(demand, inventory, products, suppliers, dt: date, z: float, review_days: int) -> DataFrame` with columns `dt, warehouse_id, product_id, reorder_point, on_hand, on_order, recommend_qty`:
    - `safety_stock = z * std_28d * sqrt(lead_time_days)`
    - `reorder_point = avg_28d * lead_time_days + safety_stock`
    - `recommend_qty = greatest(0, ceil(reorder_point + avg_28d*review_days - (on_hand + on_order)))`
    - Rows are emitted only where `on_hand + on_order < reorder_point`.

- [ ] **Step 1: Write failing tests**

```python
def test_otif_and_lead_time(spark):
    # PO1 ordered 01-01 promised 01-05: delivered 01-04 full -> OTIF; PO2 delivered 01-06 -> late
    r = supplier_performance(*supplier_fixture(spark), as_of=date(2026, 1, 10)).first()
    assert r.otif_pct == pytest.approx(50.0) and r.lead_time_p50 in (3, 5) and r.rank_in_category == 1

def test_reorder_math(spark):
    # avg_28d=10, std_28d=2, lead=4, z=1.65 -> ss=6.6, rop=46.6; on_hand=20,on_order=10 -> qty=ceil(46.6+70-30)=87
    r = reorder_recommendations(*reorder_fixture(spark), dt=date(2026, 1, 10), z=1.65, review_days=7).first()
    assert r.reorder_point == pytest.approx(46.6) and r.recommend_qty == 87

def test_no_reorder_when_stock_sufficient(spark):
    assert reorder_recommendations(*reorder_fixture(spark, on_hand=100), dt=date(2026, 1, 10), z=1.65, review_days=7).count() == 0
```

- [ ] **Step 2:** Run the tests. Expected: FAIL. **Step 3:** Implement the code. **Step 4:** Run the tests. Expected: PASS.
- [ ] **Step 5:** Commit with `git commit -m "gold: supplier performance, reorder"`.

---

### Task 9: Pipeline runner, `scm run` / `scm backfill`, end-to-end test, README

**Files:**
- Create: `src/scm/pipeline.py`, `README.md`, `tests/integration/test_pipeline_e2e.py`, `tests/unit/test_cli.py`
- Modify: `src/scm/cli.py`

**Interfaces:**
- Consumes: `ingest` (Task 5), `build_silver` (Task 6), the gold functions (Tasks 7 and 8), `preflight` (Task 1), `SourceMissing` (Task 2).
- Produces:
  - `run_day(spark, dt: date, layers: list[str], lake: str = "s3a://lake") -> dict[str, dict[str, int]]`:
    - **Bronze:** ingest every source in `sources.yaml`.
    - **Silver:** `build_silver`.
    - **Gold:** read silver dts [dt-34, dt] so the 28-day windows are complete. Write `daily_demand`, `inventory_cover` and `reorder_recommendations` for dt only, using `replaceWhere dt=D`.
    - Recompute `supplier_performance` for as_of in [dt-lookback_days, dt], so late shipments are counted (`replaceWhere as_of between …`).
    - Recompute `stockout_events` by overwriting the whole table from the full silver inventory and demand history. Note in a comment that this is a learning shortcut.
  - CLI:
    - `scm run --date 2026-01-05 [--layers bronze,silver,gold]`
    - `scm backfill --from 2026-01-01 --to 2026-01-14`
  - Both run `preflight` first. Both catch `ServiceUnavailable` and `SourceMissing` and print `No source data for <source> on <date> at <path>` (or the preflight message) to stderr, then exit 1.

- [ ] **Step 1: Write failing tests**

```python
# tests/unit/test_cli.py
def test_run_missing_date_clear_error(monkeypatch):
    monkeypatch.setattr("scm.cli.preflight", lambda *a, **k: None)
    monkeypatch.setattr("scm.cli.run_day", lambda *a, **k: (_ for _ in ()).throw(SourceMissing("pos_sales", date(2030, 1, 1), "s3a://raw/pos_sales/dt=2030-01-01")))
    monkeypatch.setattr("scm.cli.build_spark", lambda *a, **k: None)
    r = CliRunner().invoke(app, ["run", "--date", "2030-01-01"])
    assert r.exit_code == 1 and "No source data for pos_sales on 2030-01-01 at s3a://raw/pos_sales/dt=2030-01-01" in r.output

# tests/integration/test_pipeline_e2e.py  (tiny profile, 10 days generated in a module fixture)
@pytest.mark.integration
def test_run_day_twice_same_counts(services_up, seeded_tiny):
    a = run_day(spark, date(2026, 1, 10), ["bronze", "silver", "gold"])
    b = run_day(spark, date(2026, 1, 10), ["bronze", "silver", "gold"])
    assert a == b and a["gold"]["daily_demand"] > 0

@pytest.mark.integration
def test_emit_day_processes_only_new_partition(services_up, seeded_tiny):
    publish_day(spark, load_profile("tiny"), 42, date(2026, 1, 11), SOURCES)
    run_day(spark, date(2026, 1, 11), ["bronze", "silver", "gold"])
    dts = read_delta(spark, "s3a://lake/gold/daily_demand").select("dt").distinct().count()
    assert dts == 2   # 01-10 and 01-11 only
```

- [ ] **Step 2:** Run the tests. Expected: FAIL. **Step 3:** Implement `pipeline.py` and the CLI commands, and wire them into the Makefile `run` and `backfill` targets. **Step 4:** Run `make test`, then `make up && make test-all`. Expected: all PASS.
- [ ] **Step 5:** Write the README: setup (brew install uv, `make up`, `make seed PROFILE=tiny`, `make backfill FROM= TO=`), an architecture diagram in text, which source holds which dataset, a description of each KPI table, the incremental walkthrough (`scm generate --emit-day` → `scm run --date`), and a pointer to `labs/README.md`.
- [ ] **Step 6:** Commit with `git commit -m "pipeline runner, run/backfill cli, e2e test, readme"`.

---

### Task 10: Performance labs

**Files:**
- Create: `labs/_harness.py`, `labs/01_broadcast_join.py`, `labs/02_skew_salting.py`, `labs/03_pruning_pushdown.py`, `labs/04_jdbc_parallelism.py`, `labs/05_shuffle_partitions_aqe.py`, `labs/06_small_files_optimize.py`, `labs/07_caching.py`, `labs/08_window_spill.py`, `labs/README.md`
- Modify: `Makefile` (`lab N=` runs `uv run python labs/0$(N)_*.py`)
- Test: `tests/unit/test_lab_harness.py`, `tests/integration/test_labs_smoke.py`

**Interfaces:**
- Consumes: `build_spark`, `read_source`, and the silver and bronze tables from Task 9's backfill.
- Produces:
  - `Variant(name: str, conf: dict[str, str], build: Callable[[SparkSession], DataFrame])`
  - `run_variants(spark, variants: list[Variant], action: str = "noop") -> list[dict]`:
    - For each variant: set the conf, build the df, print `explain("formatted")`, time `df.write.format("noop").mode("overwrite").save()`, then restore the conf.
    - Return `[{"name", "seconds", "plan_contains": {...}}]`.
    - Print a comparison table.
  - Every lab script accepts `--smoke`, which runs on whatever data exists with no size assumptions. It opens with a docstring stating what to observe in the Spark UI (localhost:4040) and in the plan.
  - What each lab compares:
    - 01: `autoBroadcastJoinThreshold=-1` vs a `broadcast()` hint; the plan contains `SortMergeJoin` vs `BroadcastHashJoin`.
    - 02: AQE skewJoin off / on / manual salting (salt 0..15 on hot products).
    - 03: `dt` filter on S3 parquet (`PartitionFilters`) and a JDBC `where` pushdown (`PushedFilters`).
    - 04: `numPartitions` 1 / 4 / 16 on `po_lines`.
    - 05: `shuffle.partitions` 200 vs 2000 vs AQE coalesce.
    - 06: file count and read time of bronze inventory before vs after `OPTIMIZE … ZORDER BY (product_id)`.
    - 07: re-used aggregate with no cache / `MEMORY_AND_DISK` / `DISK_ONLY`.
    - 08: a window partitioned by product only vs by warehouse+product, with `spark.executor.memory` lowered to show spill (spill metrics are visible in the UI).

- [ ] **Step 1: Write a failing test**

```python
def test_run_variants_restores_conf_and_reports(spark):
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    res = run_variants(spark, [Variant("a", {"spark.sql.shuffle.partitions": "8"},
                                       lambda s: s.range(100).groupBy((F.col("id") % 3).alias("k")).count())])
    assert res[0]["name"] == "a" and res[0]["seconds"] >= 0
    assert spark.conf.get("spark.sql.shuffle.partitions") == "4"
```

- [ ] **Step 2:** Run the test. Expected: FAIL. **Step 3:** Implement the harness and the 8 labs. Then write `labs/README.md`: one section per lab covering the question, the command, what to look for, and the expected outcome on `medium`.
- [ ] **Step 4:** Run `uv run pytest tests/unit/test_lab_harness.py`. Expected: PASS. Then run the integration `test_labs_smoke`, which runs each lab with `--smoke` as a subprocess and asserts exit 0. Lab 01's output must contain both `SortMergeJoin` and `BroadcastHashJoin`.
- [ ] **Step 5:** Manual check on medium data: `make seed PROFILE=medium` → `make backfill FROM=2026-01-01 TO=2026-03-01` → `make lab N=2`. The AQE-on variant's plan shows the skew join being handled, and the timings differ.
- [ ] **Step 6:** Commit with `git commit -m "performance labs"`.
