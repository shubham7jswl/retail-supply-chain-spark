# Performance labs

Each lab runs **the same question under different settings**. For each setting it prints the physical
plan (`explain("formatted")`) and the wall time, then a comparison table. The Spark UI is at
http://localhost:4040 while a lab runs. Open the **SQL** tab to see each query's plan with runtime
metrics, and the **Stages** tab to see task counts and durations.

Before you start: seed and backfill data. The effects only show clearly on `medium`.

```bash
make up
make seed PROFILE=medium                       # ~5 GB, 60 days
make backfill FROM=2026-01-01 TO=2026-03-01
make lab N=1                                   # ... N=8;  ARGS=--smoke for a quick run on tiny data
```

The harness ([_harness.py](_harness.py)) runs the first variant once untimed, so it doesn't pay for JVM
warm-up. It also restores every setting it changed. With `action="collect"` the plan it prints is AQE's
**final** plan (`isFinalPlan=true`).

| # | Lab | Question | What to look for | Expected on `medium` |
|---|---|---|---|---|
| 1 | [Broadcast join](01_broadcast_join.py) | Shuffle both sides, or broadcast the small one? | `SortMergeJoin` + 2× `Exchange` vs `BroadcastHashJoin` | broadcast skips the ~120M-row shuffle and is several times faster |
| 2 | [Skew](02_skew_salting.py) | Hot SKUs make straggler tasks. Does AQE or salting fix it? | `SortMergeJoin(skew=true)` and `AQEShuffleRead coalesced and skewed`; in the UI, max vs median task time | AQE on ≈ salting, both well ahead of off |
| 3 | [Pruning & pushdown](03_pruning_pushdown.py) | Does the filter reach the storage layer? | `PartitionFilters: [isnotnull(dt…` vs `[]`; JDBC `PushedFilters: [*GreaterThan(ordered_qty,400)]` vs a `BatchEvalPython` node | the pruned read touches 1/60 of the files |
| 4 | [JDBC parallelism](04_jdbc_parallelism.py) | How many connections should read from Postgres? | number of tasks in the scan stage; `fetchsize=100` round trips | 4–8 partitions is best on a laptop |
| 5 | [Shuffle partitions](05_shuffle_partitions_aqe.py) | Is 200 right? What does AQE coalescing do? | `AQEShuffleRead coalesced`; task counts | AQE makes the setting mostly irrelevant; 2000 without AQE is slow |
| 6 | [Small files](06_small_files_optimize.py) | What do many tiny files cost, and what does OPTIMIZE ZORDER give back? | `numFiles` before and after; "files read by lookup" for `product_id = 42` | far fewer files, and the lookup opens only the few whose product range covers 42 (output file size capped at 16 MB so Z-order yields several files) |
| 7 | [Caching](07_caching.py) | When does `persist` pay off, and which storage level? | the **Storage** tab; time for 3 reuses vs 1 use | the cache wins with reuse and only costs when used once |
| 8 | [Window spill](08_window_spill.py) | How does window partitioning affect spill and stragglers? | "spill size" on the Window node; the straggler task on the hot SKU | `partitionBy(product_id)` spills far more |

Ideas to try next:
- Change `SALT` in lab 2.
- Raise `spark.sql.autoBroadcastJoinThreshold` in lab 1 and let AQE pick the join on its own.
- In lab 3, replace `to_date(txn_ts)` with a range on `txn_ts`.
- Run `make lab N=5` with `SPARK_DRIVER_MEMORY=2g` in `.env`.
