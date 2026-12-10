# Lesson 8: From two ports and one day to every port and fourteen days

Topic: Scaling.

Author: Nguyen Xuan Khai. Evidence: [processing engine guide](../processing_engine.md) (scaling experiment, throughput, fourteen days, standalone master), [k3s deployment](../deploy_k3s.md).

## Problem Description

The project started with one day and two ports: 235,713 observations and 370 visits. That scope is too small to evaluate analytics: only two ports can be clustered. So we scaled the engine in two directions:

- **Wider:** every usable USACE port, 368 polygons. One day is then 7,293,107 observations from 14,857 vessels.
- **Longer:** 14 days. That is 98,683,129 observations and 276,691 visits; the replay is 63.4 GB.

The hardware was one Windows laptop. WSL 2 got 7.8 GB of memory and up to 8 Spark cores, with the data on a second drive. Kubernetes was a single-node k3s cluster on the same machine. No cloud resources were bought.

Two questions followed. What limits one machine at this size? And what would actually change with more machines, automatic scaling or rented capacity, and at what cost?

## Approaches Tried

| Approach | Result |
|---|---|
| **Vertical: more cores in one process** (stream sample, 1.2 million messages) | `local[1]` 197 s → `local[2]` 126 s → `local[4]` 93–97 s → `local[8]` 61–84 s. Close to linear up to 4 cores, less beyond: the laptop's other load and its physical core count limit it |
| **Vertical: more memory** | Not possible past 7.8 GB in WSL. Memory had to come from bounding the code instead: the first all-port stream attempt and the 14-day stream report ran the machine out of memory |
| **Horizontal, same machine: Spark standalone master with 2 worker processes** (2 cores, 2 GB each) | All-port day: same SHA-256 as `local[4]`, 70 s against 61 s. The distributed code path works; there is no speed-up on one machine |
| **Horizontal on Kubernetes: Spark driver and 2 executor pods on k3s** (`spark-submit --master k8s://`) | Two-port day from HDFS: same `visits.jsonl` SHA-256 as locally, 57 s including pod start-up. The stream from Kafka on k3s: 0 unexplained against batch |
| **Horizontal across machines with Tailscale** (a second k3s node) | Run on 10 December. HDFS was moved to the node address, the worker cloned the checkout at the same path, and executors were allowed onto the worker. Two-port day: executors on both machines, every block replicated to the worker, 36 s, same SHA-256 ([multi-node guide](../deploy_multinode.md)). Streaming executors stay on the main machine |

## Final Solution

**Scale the algorithm first.** Two changes made growth in data cost proportional, not worse:

- `VesselTracker` keeps visit machines only for ports with an open visit. Going from 2 to 368 ports multiplied the observations by 31, while the batch time went from 9 s (`local[2]`) to 61 s (`local[4]`).
- Streaming state stays bounded per vessel. The all-port day ended with 65 MB of state for 11,349 vessels; at 14 days the largest buffer was 221,260 observations.

**Make the work splittable.** The key is `mmsi`, and the largest partition is only 1.021 times the mean at 14-day scale. The busiest vessel holds 0.08% of a partition. Partitions can therefore grow with executors without one vessel becoming a straggler. For the stream, the number of state partitions is fixed by the checkpoint at the first run. It must be chosen for the largest future cluster before the first start. Kafka's 4 partitions limit how many tasks can read the source in parallel.

**Resource planning, from measured footprints.**

| Resource | Measured | Planning rule |
|---|---|---|
| CPU, batch | 14 days, 368 ports: 730 s at `local[8]` | about 52 s per day per 8 cores |
| CPU, stream | 14 days: about 1 h 46 min (672 microbatches) | about 8.7 times batch, still far faster than real time (14 days of data in under 2 hours) |
| State memory | 65 MB for one all-port day | small; the default in-memory state store is enough |
| Checkpoint disk | 1.9 GB for one all-port day | reduce with `spark.sql.streaming.minBatchesToRetain` |
| Shuffle disk | about 25–30 GB for one 14-day pass | put `SPARK_LOCAL_DIRS` on a drive with free space; one partition count per process |
| Replay disk | 63.4 GB for 14 days | temporary; deleted after the run |
| k3s services | MongoDB, Kafka and dashboard: about 2 GB of memory | stop k3s when not in use |

**Auto-scaling.** Not implemented, and stated as a limit. On a real cluster, Spark on Kubernetes can add and remove executors with dynamic allocation and shuffle tracking (`spark.dynamicAllocation.enabled`, `spark.dynamicAllocation.shuffleTracking.enabled`). A cluster autoscaler then adds nodes. This suits the batch job, whose load is one large shuffle. It suits the stateful stream less: its state partitions are fixed and moving them costs state reloads. The stream is better sized for peak input and left at a fixed size. On single-node k3s neither mechanism can be shown.

**Cost optimization.**

- The default state store was kept instead of RocksDB, which was not faster and had a 40% larger checkpoint.
- Batch is about 8.7 times cheaper than streaming for the same data. Streaming is used only for freshness, and batch is the authority.
- Large temporary data (the replay, shuffle files) is deleted after use, and the services are stopped outside demos.
- A cloud cost estimate was not made, because no cloud resources were used.

## Key Takeaways

- **Fix the per-record cost before adding machines.** The port-count and state changes did more than any added core. More hardware would only have hidden the growth.
- **Vertical scaling on one laptop helped up to about 4–8 cores.** Memory, not CPU, was the hard limit, and it was solved by bounding what one process holds.
- **Equal output proves the code is ready to scale out.** The standalone master, the k3s pods and the two-machine k3s cluster gave identical hashes. That shows the code is ready for horizontal scaling, but it is not evidence of speed-up.
- **Plan the stream's partitioning up front.** The checkpoint fixes the state partition count.
- **Limits.** There was no auto-scaling. Every timing is from one shared laptop. The two-machine k3s run (10 December, [multi-node guide](../deploy_multinode.md)) gave the same hash with executors on both machines, which shows distribution, not speed-up.
