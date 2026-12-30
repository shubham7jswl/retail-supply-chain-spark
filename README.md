# Retail Supply Chain — PySpark Playground

A local playground for learning Spark on data big enough to behave like the real thing. A synthetic
retailer (stores, warehouses, suppliers, products) produces skewed, messy data in **three kinds of source**.
A bronze → silver → gold pipeline on **Delta Lake** turns it into supply chain KPIs. Then **8 labs**
change one setting at a time so you can watch what it does in the plan and the Spark UI.

```
            ┌────────────── scm generate ──────────────┐
            ▼                     ▼                    ▼
   Postgres (JDBC)          MinIO "S3" (s3a://raw)   Local files (data/landing)
   suppliers, products,     pos_sales/  (Parquet,    inventory/ (CSV, small files)
   stores, warehouses,        skewed, daily dt=)     reference/calendar, promotions
   purchase_orders,         shipments/  (JSON, late
   po_lines                   + duplicate events)
            └──────────────┬──────────┴────────────────────┘
                           ▼  scm run --date D   (idempotent per date)
   s3a://lake/bronze   raw + _ingest_ts/_source/_file, bad rows → bronze/_quarantine
   s3a://lake/silver   SCD2 suppliers & product_cost, deduped shipments (MERGE), conformed facts
   s3a://lake/gold     daily_demand, inventory_cover, stockout_events,
                       supplier_performance, reorder_recommendations
```

## Setup

Needs Docker, Java 17 and [uv](https://docs.astral.sh/uv/) (`brew install uv`). Python 3.11 is installed by uv.

```bash
cp .env.example .env         # credentials + endpoints (defaults work as-is)
uv sync                      # PySpark 4.0, delta-spark 4.0, ...
make up                      # MinIO (console http://localhost:9001, minioadmin/minioadmin) + Postgres 16
make test                    # unit tests (no Docker needed)
make test-all                # + integration tests against MinIO/Postgres
```

Integration tests never touch your data. They write to `s3a://raw/_it/`, `s3a://lake/_it/`, `data/_it/` and the
Postgres schema `it`.

To start over from empty storage: `docker compose down -v && make up`.

```bash
```

The first Spark start downloads the Delta, hadoop-aws and Postgres JDBC jars into `~/.ivy2`.

> MinIO no longer publishes free images to Docker Hub, so `docker-compose.yml` uses Chainguard's maintained
> `cgr.dev/chainguard/minio` build.

## Generate data and run the pipeline

```bash
make seed PROFILE=tiny                       # the profile's days (14) from 2026-01-01 (~50 MB); DAYS=n to override
make backfill FROM=2026-01-01 TO=2026-01-14  # bronze → silver → gold for each day, oldest first

make seed PROFILE=medium                     # 60 days, 2M sales/day (~5 GB). large = 90 days, 5M/day
```

| Profile | Products | Stores | Suppliers | Warehouses | Sales/day | POs/day | Days |
|---|---|---|---|---|---|---|---|
| tiny | 500 | 20 | 30 | 3 | 20k | 200 | 14 |
| medium | 20k | 500 | 400 | 10 | 2M | 20k | 60 |
| large | 50k | 1,000 | 1,000 | 20 | 5M | 50k | 90 |

The commands behind the Makefile: `uv run --env-file .env scm generate|run|backfill --help`.

### Incremental walkthrough

```bash
make emit DATE=2026-01-15      # scm generate --emit-day: drops one new day into every source
                               # (pass the same PROFILE you seeded with, e.g. PROFILE=medium)
make run  DATE=2026-01-15      # only the 01-15 partitions are written; reruns give the same result
```

Things to watch:
- **Late data.** About 10% of shipment events land 1–3 days after they happened. Silver re-reads the last
  3 landing days and MERGEs on `event_id`. Gold recomputes supplier performance for the last 3 days.
- **Duplicates.** About 1% of shipment events are re-sent a minute later. `dedupe_latest` keeps the newest.
- **History.** About 2% of suppliers change lead time each day, and about 2% of products change cost. In
  Postgres, `suppliers` and `products` are change logs with one row per change, stamped `updated_at`, like an
  audit or CDC table. Bronze reads the snapshot as of the run date. Silver builds SCD2 history from that
  (`valid_from`, `valid_to`, `is_current`), and the reorder KPI uses the lead time that was valid on the date.
  Rerunning an older date leaves the history alone.
- **Bad rows** go to `bronze/_quarantine/<table>`, with `_failed_rules` saying why.

## Where each dataset comes from

| Dataset | Source | What it teaches |
|---|---|---|
| suppliers, products, stores, warehouses | Postgres | JDBC reads, as-of snapshots from a change log (`DISTINCT ON`), SCD2 |
| purchase_orders, po_lines | Postgres | partitioned JDBC reads (`partitionColumn`, bounds fetched at read time), filter pushed down as a subquery |
| pos_sales | MinIO `s3a://raw/pos_sales/dt=…` Parquet | S3A, partition pruning, **skew**: top 1% of SKUs get ~32% of sales, 3 "mega" stores get 30%, holidays 3× |
| shipments | MinIO `s3a://raw/shipments/dt=…` JSON | explicit schemas, dedupe, late data |
| inventory_snapshots | local `data/landing/inventory/dt=…` CSV | CSV options, corrupt records, small files |
| calendar, promotions | local `data/landing/reference` | small tables → broadcast joins |

## Gold tables

| Table | Grain | Meaning |
|---|---|---|
| `daily_demand` | dt × warehouse × product | units sold, 7/28-day rolling averages over **calendar days** (no-sale days count as 0; in the first weeks of data, divided by the days available), 28-day std, week-over-week change |
| `inventory_cover` | dt × warehouse × product | `days_of_cover = on_hand / avg_28d`. Status is `low` below 7 days, and `no_demand` (cover left blank) when there is no demand |
| `stockout_events` | warehouse × product × run | consecutive days with zero stock and some demand (gaps-and-islands), with estimated lost units |
| `supplier_performance` | as_of × supplier × category | lead time p50/p90, on-time-in-full % over the last 30 days of POs, rank within category |
| `reorder_recommendations` | dt × warehouse × product | `ROP = avg_28d·lead_time + z·std_28d·√lead_time` with z = 1.65. Recommends `ROP + avg_28d·7 − (on_hand + on_order)` |

Thresholds live in `conf/pipeline.yaml`. Spark, S3A and jar settings are in `conf/spark.yaml`, and the
sources are in `conf/sources.yaml`.

## Labs

See [labs/README.md](labs/README.md). Run with `make lab N=1` … `make lab N=8` once `medium` data is
seeded and backfilled. The Spark UI is at http://localhost:4040 while a lab runs.

## Layout

```
conf/            spark.yaml, sources.yaml, pipeline.yaml
src/scm/         session, config, schemas, io/ (readers, writers), generate/, quality,
                 bronze/, silver/, gold/, pipeline, cli
labs/            01–08 tuning experiments + shared harness
tests/unit       local SparkSession, no Docker
tests/integration  needs `make up`
```

## Versions

PySpark 4.0.5, delta-spark 4.0.1, hadoop-aws 3.4.1 (it must match `pyspark/jars/hadoop-client-api-*.jar`),
PostgreSQL JDBC 42.7.4, Postgres 16.

Spark 4 runs in ANSI mode, so dividing by zero raises an error. The KPIs guard every division.
Delta 4.0 can't take `BETWEEN` inside `replaceWhere`; write `>= … and <= …` instead.

## Known simplifications

- Inventory levels are generated independently of demand. A PO's supplier is also picked independently of
  the products on it. Cover, stockout and reorder outputs exercise the Spark logic, but they don't tell a
  coherent business story.
- `stockout_events` is rebuilt from the full history on every run (a learning shortcut).
