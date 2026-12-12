# Lesson 2: The same visits, whatever the partitioning

Topic: Data Processing with Spark.

Evidence: [processing engine guide](../processing_engine.md), [k3s deployment](../deploy_k3s.md).

## Problem Description

The batch engine turns canonical AIS observations into port visits. A visit is not an aggregate: it comes from a state machine that reads one vessel's observations in time order. Entry is confirmed after 10 minutes inside a port, exit after 10 minutes outside, and a gap of more than 30 minutes breaks continuity. The engine therefore needs a complete, ordered history per vessel. Plain `groupBy` aggregations and window frames cannot express this.

The input grew from one day and two ports (235,713 observations) to fourteen days and every usable port (98,683,129 observations, 14,857 vessels on one day). All runs were on one laptop: Spark 3.5.7 in WSL 2 with 7.8 GB of memory. The engine had to meet four requirements:

- **Determinism.** The same input must give the same `visits.jsonl` SHA-256, whatever the partition count, master or input order. Serving activates a batch generation only through that hash.
- **Bounded memory.** No step may hold a vessel's full history, or all results, in one process.
- **Partition balance.** Vessel activity varies widely, and the key is the vessel.
- **Plan quality.** The plan must have as few shuffles and scans as possible, and the choice must be visible in the physical plan.

## Approaches Tried

| Approach | Result |
|---|---|
| Week-four prototype (`spark_core.py`): repartition by `mmsi`, sort, one visit machine **per port** for every vessel, visits written as JSON strings to Parquet without the serving manifest, laptop-specific configuration | Correct for two ports. With 368 ports, every observation passed through 368 machines, and the output could not be imported without a separate conversion |
| Spark standalone master with two worker processes (2 cores, 2 GB each) on the same laptop, instead of `local[4]` | Same artifact SHA-256, 70 s against 61 s: it checks the non-local code path (package shipping, executors), not a speed-up |
| Partition count sweep on the stream (4, 8 and 16 at `local[4]` and `local[8]`) | 4 → 96 s, 8 → 93–97 s at `local[4]`; 8 → 61–84 s, 16 → 89 s at `local[8]`. The count barely matters once it is at least the number of cores |
| Skew command over several partition counts in one process, at 14-day scale | Each pass kept about 25–30 GB of shuffle files until the process ended, so only the 4-partition pass could be kept on the disk |

## Final Solution

**One shuffle, one sort, one pass.** `engine.run_batch` reads Parquet with an explicit schema and validates identities before writing anything. It then runs `repartition(n, "mmsi")` and `sortWithinPartitions("mmsi", event time, "logical_id", "source_record_id")`. `mapPartitions` runs the pure state machine from `visits.py` over each vessel in order. The physical plan saved with every artifact (`spark-plan.txt`) shows this directly: `FileScan parquet` (13 columns read) → `Exchange hashpartitioning(mmsi, 8), REPARTITION_BY_NUM` → `Sort` → Python map. There is no second exchange, no join and no aggregate.

**Memory management.**

- The output schema is declared, so Spark does not infer it.
- The result is `persist()`ed once, because it is used both for the count checks and for the ordered write. It is unpersisted afterwards.
- `visits.VesselTracker` keeps a machine only for ports where the vessel has an open visit. The work per observation no longer grows with the number of ports. It equals one machine per port on 40 random seven-port tracks, and the two-port artifacts keep their SHA-256.
- The driver gets 3 GB, and Spark's shuffle directory (`SPARK_LOCAL_DIRS`) sits on a separate drive with free space.

**Determinism.**

- Visits are sorted by `(mmsi, port_id, first_inside, visit_id)` and serialized canonically.
- The artifact directory gets its final name only after the manifest is written, so a failed run leaves nothing.
- The package reaches executors through `addPyFile`, so workers need no checkout.

**Partition tuning.** Partitioning by `mmsi` keeps a vessel inside one task. At 14-day scale with 4 partitions, each partition held 24.10 to 25.19 million rows, so the largest was 1.021 times the mean. The busiest vessel held 0.08% of a mean partition. Skew is therefore not a problem for this key, and the partition count can follow the core count.

**Cost-based optimization.** The plan is an `AdaptiveSparkPlan`, so Adaptive Query Execution (AQE) is on. AQE does not merge the shuffle partitions, because the repartition has an explicit count (`REPARTITION_BY_NUM`). We chose this so that the partition count is a controlled, recorded parameter. Spark's statistics-based cost-based optimizer (`spark.sql.cbo.enabled`) chooses join orders and join strategies. The engine plan has no join, so the optimizer has nothing to decide here and we did not enable it. The join-strategy experiments (broadcast against sort-merge, with saved plans) belong to the analytics component and are reported there.

| Run | Input | Visits | Time | Check |
|---|---|---|---|---|
| 1 Jan 2024, 2 ports, `local[2]` | 235,713 obs. | 370 | 9 s | every field equals the earlier local run |
| 2–15 Jan 2024, 2 ports, `local[2]` | 3,264,274 obs. | 5,081 | 46 s | every field equals the earlier 14-day run |
| 1 Jan 2024, 368 ports, `local[4]`, 8 partitions | 7,293,107 obs. | 20,487 | 61 s | imports into serving; analytics clusters 58 ports |
| Same, Spark standalone master, 2 workers | same | same | 70 s | same SHA-256 as `local[4]` |
| 1 Jan 2024, 2 ports, Spark pods on k3s, HDFS input | 235,713 obs. | 370 | 57 s (with pod start) | SHA-256 `e9cd0334…`, identical to the local run |
| 2–15 Jan 2024, 368 ports, `local[8]`, 32 partitions | 98,683,129 obs. | 276,691 | 730 s | restricted to 2 ports: same 5,081 `visit_id` values as the published artifact |

The 14-day parity check found 17 visits that differ only in fields describing neighbouring observations, such as `maximum_gap_seconds` and `possible_exit_by`. The all-port data also holds the vessel's positions outside the two-port region, so the next observation after a visit is now visible. This is a real change of information, not an engine error.

## Key Takeaways

- **Sequential logic.** When the logic is a state machine over ordered events, use a single `repartition` on the entity key plus `sortWithinPartitions`. The plan then has exactly one shuffle and no global sort.
- **Determinism.** Make the output deterministic, and check equality by hash. That one check proved that the standalone master, the k3s pods, the partition counts and the new `VesselTracker` changed nothing.
- **Work per record.** Keep state only where it is needed. One machine per port made the work grow with the boundary layer, and keeping only open visits removed that growth.
- **Persist with care.** Persist only a result that is used more than once, and release it. The preparation job ran out of memory when it cached intermediate results at 15 days (see [Lesson 1](lesson-data-ingestion.md)).
- **Read the physical plan before tuning.** With no join, the cost-based optimizer was irrelevant. AQE's partition coalescing was disabled by our own explicit count, and that was intended.
- **Limits.** Every timing in this lesson is from one laptop (multi-machine runs are in [Lesson 8](lesson-scaling.md)). The standalone master and k3s runs check the distributed code path, not speed-up across machines.
