# Design: PySpark Retail Supply Chain Playground

## Context
The user is a Senior Data Engineer who wants a PySpark app built from scratch. It reads large data from several kinds of source (S3, local files, a relational database) and models a retail supply chain. **Purpose (stated by the user): learning and experimentation.** The supply chain domain is the realistic storyline. The real goal is hands-on practice with four areas the user picked: **multi-source ingestion, performance tuning, incremental lakehouse processing, and window analytics.** Success means they can run the pipeline end to end on a laptop with data big enough to show real Spark behaviour (shuffles, skew, spills), and then run guided experiments that change one setting at a time and show the effect.

## Goals / Non-goals / Anti-goals
- **Goals:** one-command local infrastructure; a synthetic data generator with a size setting; a pluggable reader layer covering S3, local files and JDBC; bronze → silver → gold layers on Delta Lake with daily incremental runs; supply chain KPIs built with window functions; numbered tuning "labs"; tests.
- **Non-goals:** real AWS or cloud deployment, orchestration (Airflow), dashboards and BI, streaming, multi-node cluster (can be added later, see Approaches B).
- **Anti-goals:** data so small or uniform that tuning makes no difference; "magic" abstractions that hide the Spark API (the point is to learn Spark, so the code should read as plain DataFrame code); a heavy setup that takes longer to fix than to learn from.

## Constraints (verified on the machine)
- macOS, 16 GB RAM, 10 cores, Java 17 (OK for Spark), Docker installed (the engine may need starting). System Python is 3.9, so **the project uses Python 3.11 via `uv`** (my call).
- Data must fit on the laptop. Profiles are `tiny` (~50 MB, for tests), `medium` (~5 GB, default), `large` (~20 GB).

## Approaches (user picked A)
- **A. Local Spark + Docker for the dependencies (chosen).** PySpark runs on the host in `local[*]`. MinIO (stands in for S3) and Postgres run in Docker Compose. Delta Lake for the lakehouse. Fastest to iterate on, easy to debug in the IDE, most RAM goes to Spark. Trade-off: one machine, so there is no shuffle across separate executor machines.
- B. Full Spark standalone cluster in Docker (master + 2 workers). Realistic executor behaviour, but heavy on 16 GB and slow to iterate. Can be layered on later because the pipeline only depends on `SparkSession` config.
- C. No Docker (moto for S3, SQLite for the database). Lightest, but behaves unrealistically, which defeats the learning goal.

## Design

### Domain & data sources
Which kind of source each dataset comes from is chosen to exercise a different reader:

| Dataset | Source | Format / notes | Teaches |
|---|---|---|---|
| `suppliers`, `products`, `stores`, `warehouses` | **Postgres** | tables; supplier terms and product cost change over time | JDBC reads, SCD2 |
| `purchase_orders`, `po_lines` | **Postgres** | large table (millions of rows), numeric PK | partitioned JDBC reads (`partitionColumn`/`numPartitions`), pushdown |
| `pos_sales` (the big fact) | **MinIO S3** `s3a://raw/pos_sales/dt=YYYY-MM-DD/` | Parquet, daily partitions, **Zipf-skewed** SKUs and 3 "mega stores", holiday spikes | S3A config, partition pruning, skew |
| `shipments` events | **MinIO S3** `s3a://raw/shipments/` | JSON lines, **up to 3 days late**, occasional duplicates | schema enforcement, dedupe, late data |
| `inventory_snapshots` | **Local** `data/landing/inventory/` | CSV per warehouse per day, lots of small files | CSV options, small-files problem |
| `calendar`, `promotions` | **Local** | CSV / JSON, small | broadcast joins |

### Generator (`scm.generate`)
Written in PySpark (`spark.range` + deterministic hashing) so it scales to GB sizes without pandas. Takes `--profile` and `--days`, plus `--emit-day DATE` to drop one new daily batch for incremental practice. Writes to Postgres (JDBC write), MinIO and local landing folders. Fixed seed so runs are reproducible.

### Pipeline layers (Delta tables in `s3a://lake/{bronze,silver,gold}`)
- **Bronze:** raw append with ingest metadata (`_ingest_ts`, `_source`, `_file`). Explicit schemas, never inferred. Bad records are routed to a `_quarantine` table.
- **Silver:** cleaned and conformed. `MERGE` upserts keyed on the business key. Shipments dedupe with a window over `event_id` and keep the latest. SCD2 for `suppliers` and `product_cost` (`valid_from`, `valid_to`, `is_current`). Late-arriving shipments are reprocessed over a 3-day lookback window.
- **Gold (KPIs, built with window functions):**
  - `daily_demand`: units by sku × store × day, 7- and 28-day rolling averages, week-over-week change.
  - `inventory_cover`: on-hand ÷ 28-day average demand = days of cover; flags anything under its threshold.
  - `stockout_events`: runs of zero on-hand while demand exists (gaps-and-islands with `lag` and a running sum).
  - `supplier_performance`: lead time p50/p90, on-time-in-full (OTIF) %, ranked per category.
  - `reorder_recommendations`: reorder point = average demand × lead time + safety stock, compared with on-hand plus on-order.

### Reader/writer layer
`scm/io/` has one small registry: `read(source_cfg) -> DataFrame` with `S3Reader`, `LocalReader` and `JdbcReader`, all driven by `conf/sources.yaml`. These are thin wrappers that stay visible plain Spark code (see anti-goals). Spark, S3A and Delta settings live in `conf/spark.yaml`, with environment overrides through `.env`.

### Performance labs (`labs/NN_*.py` plus `labs/README.md`)
Each lab runs the same query with different settings, prints `explain("formatted")` and the wall time, and tells you what to look for in the Spark UI (localhost:4040):
1. Broadcast vs sort-merge join (products × pos_sales)
2. Skew: AQE skew-join vs manual salting on hot SKUs
3. Partition pruning and predicate pushdown (S3 Parquet + JDBC)
4. JDBC parallelism: `numPartitions` and fetch size
5. Shuffle partitions and AQE coalescing
6. Small files: compaction with Delta `OPTIMIZE` / Z-ORDER
7. Caching and persist levels, and when it hurts
8. Window functions: partitioning choice and spill

### CLI & layout
Project at `~/projects/retail-supply-chain-spark/` (my call).
```
docker-compose.yml        # minio, minio-init (buckets), postgres
Makefile                  # up, down, seed PROFILE=, run DATE=, backfill FROM= TO=, test, lab N=
pyproject.toml            # uv; pyspark, delta-spark, pyyaml, typer, pytest, chispa
conf/{spark,sources,pipeline}.yaml
src/scm/
  session.py              # SparkSession builder (Delta + S3A + JDBC jars via spark.jars.packages)
  io/{readers,writers}.py
  generate/               # synthetic data per dataset
  bronze/ silver/ gold/   # one module per table
  quality.py              # simple expectations (not-null, unique, ranges) -> quarantine
  cli.py                  # `scm generate|run|backfill`
labs/
tests/{unit,integration}/
```
`scm run --date D --layers bronze,silver,gold` is idempotent: rerunning the same date gives the same result.

### Versions (builder pins exact versions)
PySpark 4.0.x with the matching `delta-spark`, and `hadoop-aws` matching Spark's bundled Hadoop. Postgres 16, latest MinIO. If any of these combinations doesn't work together, fall back to PySpark 3.5.x with Delta 3.2.

## Calls I made (for the user to check)
Python 3.11 via uv; Delta Lake rather than Iceberg; which source holds which dataset (table above); the generator is written in PySpark; the project location; Typer CLI and Makefile; data size profiles; the KPI list; the 8 labs.

## Left to the builder
Exact column lists per table, the shape of the Zipf and skew parameters, safety-stock formula details, test fixture contents, the exact jar versions.

## Verification
1. `make up` → MinIO console at :9001 shows the `raw` and `lake` buckets, and Postgres accepts connections.
2. `make seed PROFILE=tiny` → row counts are printed for each source.
3. `make test` → unit tests (chispa DataFrame asserts for dedupe, SCD2, gaps-and-islands, reorder math) pass. The integration test runs the full pipeline on `tiny` against Docker and checks the gold row counts and an idempotent rerun.
4. `make seed PROFILE=medium` then `make backfill`, then `scm generate --emit-day` followed by `scm run --date` → only the new partition is processed, and a late shipment updates silver.
5. `make lab N=2` → the explain plan shows the skew-join optimization, and the timing difference prints.

## Next step after approval
Invoke `superpowers:writing-plans` to turn this design into a step-by-step implementation plan (test-first).
