# Lesson 2: The same visits, whatever the partitioning

Topic: Data Processing with Spark. Evidence: [processing engine guide](../processing_engine.md), [k3s deployment](../deploy_k3s.md).

## Problem Description

- **Context.** The batch engine turns canonical observations into port visits. A visit is not an aggregate. It comes from a state machine that reads one vessel's observations in time order: entry is confirmed after 10 minutes inside a port, exit after 10 minutes outside, and a gap of more than 30 minutes breaks continuity.
- **Challenges.** The input grew from one day and two ports (235,713 observations) to fourteen days and every usable port (98,683,129 observations), on a laptop with 7.8 GB of memory. Plain `groupBy` aggregations and window frames cannot express the state machine.
- **System impact.** Serving activates a batch result only through its SHA-256, so the output must be identical whatever the partition count, master or input order.

## Approaches Tried

| Approach | Result |
|---|---|
| Prototype with one visit machine per port for every vessel | Correct for two ports. With 368 ports, every observation passed through 368 machines |
| Spark standalone master with two worker processes on the same laptop | Same SHA-256, 70 s against 61 s for `local[4]`: it checks the distributed code path, not speed |
| Partition counts 4, 8 and 16 | The count barely matters once it is at least the number of cores |

## Final Solution

**Ordering the input.** `engine.run_batch` reads Parquet with an explicit schema, runs `repartition(n, "mmsi")` and `sortWithinPartitions` by vessel and event time, then applies the state machine in `mapPartitions`. The saved input plan (`spark-plan.txt`) ends before the Python map. It shows a Parquet scan of 13 columns, one hash exchange by MMSI and one sort within partitions. After reconstruction, the engine checks counts and sorts visits globally for reproducible output.

`visits.VesselTracker` keeps a machine only for ports where the vessel has an open visit, so the work per observation no longer grows with the number of ports. It equals one machine per port on 40 random seven-port tracks.

| Run | Input | Visits | Time | Check |
|---|---:|---:|---:|---|
| 1 Jan 2024, 2 ports, `local[2]` | 235,713 obs. | 370 | 9 s | every field equals the earlier run |
| 1 Jan 2024, 368 ports, `local[4]` | 7,293,107 obs. | 20,487 | 61 s | same SHA-256 on the standalone master (70 s) |
| 1 Jan 2024, 2 ports, Spark pods on k3s, HDFS input | 235,713 obs. | 370 | 57 s (with pod start) | SHA-256 `e9cd0334…`, identical to the local run |
| 2–15 Jan 2024, 368 ports, `local[8]`, 32 partitions | 98,683,129 obs. | 276,691 | 730 s | restricted to 2 ports: the same 5,081 `visit_id` values |
| 1–31 Jan 2024, 368 ports, `local[8]`, 64 partitions | 221,295,480 obs. | 589,645 | 2,049 s | visits starting on 1 January equal the one-day run (20,487) |

The early 1 January run kept 7,293,107 observations after removing duplicates and conflicts. The regional filter in Lesson 1 excludes another 22,331 rows, leaving 7,270,776. Both runs yielded 20,487 visits starting that day.

## Key Takeaways

- **Job optimization.** For a state machine over ordered events, use one `repartition` on the entity key plus `sortWithinPartitions`. This orders the input in one shuffle.
- **Memory management.** The output schema is declared, so Spark does not infer it. The result is persisted once because it feeds both the count checks and the write, and it is released afterwards. The driver gets 3 GB, and shuffle files (`SPARK_LOCAL_DIRS`) go to a drive with free space.
- **Partition tuning.** Partitioning by `mmsi` keeps a vessel inside one task. At 14-day scale the largest of 4 partitions held 1.021 times the mean, and the busiest vessel held 0.08% of a partition, so the count can simply follow the core count.
- **Cost-based optimization.** The plan is an `AdaptiveSparkPlan`, but AQE does not coalesce our shuffle because the partition count is explicit (`REPARTITION_BY_NUM`), which we chose so that it is recorded. The cost-based optimizer chooses joins, and the engine has none; join strategies are compared in Section 3.5.
- **Recommendation.** Make the output deterministic and check equality by hash. One hash proved that the standalone master, the k3s pods, the partition counts and `VesselTracker` changed nothing.
- **Limits.** Every timing here is from one laptop; multi-machine runs are in Lesson 8.
