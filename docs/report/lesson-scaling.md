# Lesson 8: From two ports and one day to every port and a month

Topic: Scaling. Evidence: [processing engine guide](../processing_engine.md), [multi-node guide](../deploy_multinode.md#three-machines-12-december-2026), [month manifest](../evidence/batch-all-ports-2024-01-01_31.json).

## Problem Description

- **Context.** The project started with one day and two ports: 235,713 observations and 370 visits. That is too small for analytics, because only two ports can be clustered. We scaled wider (all 368 usable ports, 7.3 million observations per day) and longer (14 days, then the whole of January).
- **Challenges.** The hardware was one laptop with 7.8 GB for WSL, later joined by two worker VMs on teammates' MacBooks over Tailscale. No cloud resources were bought.
- **System impact.** We needed to know what limits one machine, and what more machines actually change.

## Approaches Tried

| Approach | Result |
|---|---|
| **Vertical: more cores in one process** (stream sample) | `local[1]` 197 s, `local[2]` 126 s, `local[4]` 93–97 s, `local[8]` 61–84 s: 2.1 times faster on 4 cores and 2.7 times on 8 |
| **Vertical: more memory** | Not possible past 7.8 GB; memory had to come from bounding what one process holds |
| **Horizontal on one machine** (standalone master; k3s pods) | Same SHA-256 as `local[4]` (70 s against 61 s); the distributed code path works, without a speed-up |
| **Horizontal across three machines** (three days, all ports, one 3-core executor per machine) | Same hash in every run. On Wi-Fi: one machine 261 s and 247 s; two machines 157–286 s; three machines 230 s and 237 s. The same pair took 157 s and 249 s in consecutive runs. On a phone hotspot: one machine 243 s, three 366 s |

## Final Solution

**Scale the algorithm first.** `VesselTracker` keeps visit machines only for ports with an open visit. Going from 2 to 368 ports multiplied the observations by 31, while batch time went from 9 s to 61 s. Streaming state stays bounded per vessel: the all-port day ended with 65 MB of state for 11,349 vessels.

**The whole month.** On 12 December the batch engine ran over all 31 days of January: 221,295,480 observations and 589,645 visits from 22,951 vessels in 266 ports, in 2,049 s (34 minutes) with `local[8]`. Time grew 2.8 times for 2.2 times the observations of the 14-day run on the same machine.

**Three machines.** With one DataNode and one executor per machine, results were identical on one, two and three machines, and a job survived the loss of a worker (Lesson 11). Speed did not improve reliably. The workers are VMs behind user-mode networking on shared Wi-Fi, and the run-to-run variation was larger than the effect of a machine. On the hotspot (about 10–14 MB/s between machines) more machines were slower, because a single machine shuffles in memory.

| Resource | Measured | Planning rule |
|---|---|---|
| CPU, batch | 14 days, 368 ports: 730 s at `local[8]` | about 52 s per day per 8 cores |
| CPU, stream | 14 days: about 1 h 46 min | about 8.7 times batch, still far faster than real time |
| State memory | 65 MB for one all-port day | the default in-memory state store is enough |
| Checkpoint and shuffle disk | 1.9 GB per day; 25–30 GB per 14-day shuffle | `minBatchesToRetain`; `SPARK_LOCAL_DIRS` on a free drive |
| Replay disk | 63.4 GB for 14 days | temporary, deleted after the run |

## Key Takeaways

- **Horizontal and vertical scaling.** Fix the per-record cost before adding machines. More cores helped up to 8 in one process; memory, not CPU, was the hard limit.
- **Horizontal across machines.** Equal output proves the code is ready to scale out, but it is not evidence of speed-up. Measure twice: one run gave 1.58 times for two machines, and the repeat gave 0.99 times.
- **Auto-scaling.** Not implemented. On a real cluster, Spark dynamic allocation with shuffle tracking would suit the batch job. The stateful stream suits it less, because its state partitions are fixed by the checkpoint, so it is better sized for peak input.
- **Cost optimization.** Batch is about 8.7 times cheaper than streaming for the same data, so streaming is used only for freshness. Large temporary data is deleted after use, and the default state store was kept because RocksDB was not faster.
- **Limits.** The timings come from laptops and VMs on shared networks. A real speed-up test needs wired machines without VMs and a longer job, repeated.
