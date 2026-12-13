# Lesson 6: A stream 30 times slower than batch

Topic: Performance Optimization. Evidence: [processing engine guide](../processing_engine.md#streaming-throughput-20-november-2026-real-data-sample), [storage layout experiment](../evidence/storage-layout-2024-01-01_15/).

## Problem Description

- **Context.** The first all-port stream of one day took 31 min 26 s for 46 of its 49 microbatches, while batch took 61 s for the same day.
- **Challenges.** At that speed the 14-day stream (98.7 million messages) would have taken about 8 hours. Adding cores did not help.
- **System impact.** The speed layer could not keep up with its own replay, and long runs blocked the laptop for the rest of the work.

## Approaches Tried

All timings use one fixed sample: the first 8 half-hour replay files of 1 January, all ports (1,208,054 messages, 9 microbatches, 53,739 updates).

| Approach | Result |
|---|---|
| More cores on the original code (`local[4]`) | 305 s; cores stayed idle because the state step ran inside one task |
| Profiling the state function with `cProfile` | Most time was in a pure-Python SHA-256 whose state was copied for every update |
| RocksDB state store | Not faster (70 s against 61–84 s at `local[8]`), and its checkpoint was 40% larger |

## Final Solution

**Bottleneck 1: the digest.** The digest now uses OpenSSL's SHA-256 through `ctypes`, checked against `hashlib` at import. The saved state stays interchangeable with the old version, so old checkpoints still resume.

**Bottleneck 2: the single-file write.** The sink used `coalesce(1)`, which made Spark run the whole stateful step inside one task. The sink now caches the microbatch result, writes per-partition metrics first (which runs the state step in parallel), and writes the single updates file from the cache. The cache is released at the end of the microbatch.

| Code and setting | Wall time |
|---|---:|
| Original code, `local[4]` | 305 s |
| New code, `local[1]` | 197 s |
| New code, `local[4]` | 93–97 s |
| New code, `local[8]` | 61–84 s |

All settings produced 53,739 equivalent updates after excluding `emitted_at` and the stream name in the cohort and update IDs. On the full 14 days, batch took 730 s and streaming about 1 h 46 min: streaming is now about 8.7 times slower than batch, down from 30 times.

**Partition pruning and bucketing.** We measured both on the canonical observations of the two core ports for 1–15 January (3,499,987 rows), with saved physical plans. A three-day query on day partitions selected 3 of 15 partitions (52.0 MB instead of 267.6 MB, 5.1 times less), shown as `PartitionFilters` in the plan. Both layouts took 0.43 s at this size. Bucketing both sides of a join on `mmsi` into 8 buckets removed the two shuffles before the sort-merge join (`Bucketed: true`), and the median join time fell from 2.05 s to 1.29 s. Both layouts gave identical results. The batch engine reads whole periods and has no join, so it keeps plain day partitions.

## Key Takeaways

- **Bottleneck analysis.** Profile before tuning. Both bottlenecks were in our own code, and no Spark setting fixed them.
- **Caching.** `coalesce(1)` does not just merge output files; it pulls the upstream computation into one task. Cache first and write the small file from the cache, and cache only a result that is used more than once.
- **Query optimization.** Read the physical plan. `PartitionFilters` and `Bucketed: true` show whether pruning and bucketing actually happen, which timing alone cannot show at small sizes.
- **Resource allocation.** Choose settings from a sweep with an equality check. Repeated runs varied by about 20%, so smaller differences were not treated as results. The default state store was kept, because our state (65 MB) fits in memory.
- **Limits.** All measurements are on one shared laptop. The remaining 8.7 times gap between stream and batch is not yet broken down.
