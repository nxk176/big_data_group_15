# Lesson 6: A stream 30 times slower than batch

Topic: Performance Optimization.

Author: Nguyen Xuan Khai. Evidence: [processing engine guide](../processing_engine.md#streaming-throughput-20-november-2026-real-data-sample) (streaming throughput, scaling experiment, fourteen days).

## Problem Description

The first all-port stream of one day took **31 min 26 s for 46 of its 49 microbatches**. The batch run of the same day took 61 s, so streaming was about 30 times slower. At that speed the 14-day stream (98.7 million messages, 672 microbatches) would have taken about 8 hours on the laptop. Batch time grew with the boundary layer too, because every observation was fed to one machine per port.

The goal was to find the real bottlenecks, remove them without changing any output, and pick the resource settings (cores, partitions, state store, memory) from measurements rather than defaults.

## Approaches Tried

All timings below use one fixed sample: the first 8 half-hour replay files of 1 January at all-port scope. That is 1,208,054 messages in 9 microbatches, producing 53,739 updates, with a 3 GB driver.

| Approach | Result |
|---|---|
| More cores on the committed code (`local[4]`, 8 partitions) | 305 s. Cores were idle: the state step ran inside one task |
| Profiling the per-vessel state function outside Spark with `cProfile`, on the real replay files | Most time was in a pure-Python SHA-256, whose state was copied for every update to keep `source_digest` resumable |
| RocksDB state store instead of the default in-memory store | 99 s against 93–97 s at `local[4]`; 70 s at `local[8]`, 16 partitions. Not faster, and its checkpoint was 40% larger (415 MB against 300 MB) |
| Partition count 4, 8 or 16 | 96, 93–97 and 89 s: within run-to-run noise |
| `persist()` of intermediate results in the data component's preparation | Failed after 6.7 hours with `OutOfMemoryError` at 15 days. Staging to Parquet ran in 21 minutes (see [Lesson 1](lesson-data-ingestion.md)) |

## Final Solution

**Bottleneck 1: the digest.** The digest now uses OpenSSL's SHA-256 through `ctypes` when it is available. At import it is checked against `hashlib`. The pure-Python version stays as a fallback, and the saved state is interchangeable between the two, so old checkpoints still resume.

**Bottleneck 2: the single-file write.** The sink used `coalesce(1)` before writing updates. Spark then ran the whole stateful step inside that one task. The sink now caches the microbatch result, writes the per-partition metrics first (which runs the state step in parallel), and writes the single updates file from the cached result. Caching is used only where one result feeds two writes, and it is released at the end of the microbatch.

**Query optimization in the batch plan.**

- One `Exchange hashpartitioning(mmsi)` and one `Sort`, with no second shuffle.
- A declared output schema, so Spark makes no inference pass.
- Parquet reads only the 13 needed columns (`ReadSchema` in `spark-plan.txt`).
- `VesselTracker` keeps visit machines only for ports with an open visit, so the work per observation does not grow with the 368 ports.

**Resource allocation, chosen from the sweep.**

| Code and setting | Wall time | Checkpoint |
|---|---:|---:|
| Committed code, `local[4]`, 8 partitions | 305 s | – |
| New code, `local[1]`, 8 partitions | 197 s | 299.5 MB |
| New code, `local[2]`, 8 partitions | 126 s | 299.5 MB |
| New code, `local[4]`, 8 partitions | 93–97 s | 299.5 MB |
| New code, `local[8]`, 8 partitions | 61–84 s | 299.5 MB |
| New code, RocksDB, `local[8]`, 16 partitions | 70 s | 415.6 MB |

Every setting gives the same 53,739 updates. With the same stream name, the old and the new code give byte-identical updates. The improvement is 3.2 times at the same setting and 4–5 times with 8 cores. We kept the defaults: the in-memory state store, 8 cores, and partitions equal to at least the core count. On the full 14 days, batch took 730 s (`local[8]`, 32 partitions) and streaming about 1 h 46 min. Streaming is now about 8.7 times slower than batch for the same data, down from 30 times.

**Partition pruning and bucketing.** `scripts/storage_layout_experiment.py` measures both on the canonical observations of the two core ports, 1–15 January 2024 (3,499,987 rows), with saved physical plans ([results and plans](../evidence/storage-layout-2024-01-01_15/)). Adaptive execution was off for this experiment so that the scan metrics of one fixed plan could be read.

| Experiment | Without | With | Same result |
|---|---|---|---|
| Three-day query (5–7 January, observations and vessels per day). Without: one flat copy. With: partitioned by `day`, as preparation publishes it | 15 files selected (267.6 MB), 3,499,987 rows scanned | `PartitionFilters: [(day >= 2024-01-05), (day <= 2024-01-07)]`; 3 of 15 partitions selected (52.0 MB), 717,824 rows scanned | yes |
| Join of observations and reconciled visits on `mmsi` (sort-merge join, broadcast disabled), counted per port. Without: plain Parquet. With: both sides bucketed and sorted by `mmsi` into 8 buckets | 2 `Exchange hashpartitioning(mmsi)` before the join; 1.91–2.15 s over 3 runs | no shuffle before the join (`Bucketed: true` on both scans); 1.23–1.52 s (median 1.29 s against 2.05 s); writing the two bucketed tables took 6.2 s once | yes: 33,169,974 observation-visit pairs |

Pruning cut the size of the files selected for the scan by 5.1 times, and the rows scanned by 4.9 times. Both queries took 0.43 s, so at this size no time is saved; it grows with the number of days outside the filter. Bucketing removes the two shuffles of every later join on `mmsi`, at the cost of writing the tables once. It pays when the same key is joined repeatedly. The batch engine has no join and reads whole periods, so it keeps the plain day partitions.

**Memory and disk.**

- The driver got 3 GB, and Spark's shuffle files went to a separate drive (`SPARK_LOCAL_DIRS`).
- The default store keeps several state versions, so a one-day checkpoint reached 1.9 GB. `--conf spark.sql.streaming.minBatchesToRetain=N` lowers this when disk is short.
- The report after the stream was rewritten to read one microbatch at a time: 3.4 GB peak, 6 minutes for 4.6 million updates, where it had run out of memory before.

## Key Takeaways

- **Profile before tuning.** Both bottlenecks were in our own code. No Spark setting fixed them: more cores did nothing while one task did all the work.
- **Watch `coalesce`.** `coalesce(1)` does not just merge output files. It pulls the upstream computation into one task. Cache first and write the small file from the cache.
- **Keep a fixed sample and an equality check.** Every optimization here was accepted only when the updates stayed identical. Repeated runs varied by about 20% (61 and 84 s), so smaller differences were not treated as results.
- **Defaults can win.** RocksDB is the right choice for state larger than memory. Ours was 65 MB, so RocksDB only added checkpoint size.
- **Partition and bucket for the queries you run.** A `day` partition turns a date filter into skipped directories; buckets on the join key remove the shuffle of repeated joins. Both are visible in the physical plan (`PartitionFilters`, `Bucketed: true`), so check the plan, not only the time.
- **Limits.** All measurements are on one shared laptop. Trigger interval and executor memory per core were not studied, and the remaining 8.7 times gap (Python state function, Arrow conversion per group, one file per microbatch) is not yet broken down. The pruning and bucketing data are 3.5 million rows, too small to show time savings at scale.
