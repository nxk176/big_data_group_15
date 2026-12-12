# Lesson 11: Losing a DataNode, a broker or a half-written file

Topic: Fault Tolerance (HDFS and Kafka).

Serving-side fault tolerance (MongoDB generations, backup and restore) is in [Lesson 12](lesson-fault-tolerance-mongodb.md). Evidence: [k3s deployment](../deploy_k3s.md#losing-a-datanode), [data and infrastructure guide](../data_infrastructure.md).

## Problem Description

The storage and transport layer must survive the failures a small cluster actually sees, without losing or silently duplicating data:

- a DataNode (disk or process) disappears while data is being read;
- the Kafka broker stops and starts again;
- a producer retries a send whose acknowledgement was lost;
- a preparation job crashes halfway through writing;
- a message is lost, altered or reordered somewhere between producer and consumer.

For each case we wanted evidence, not assumptions: a test that injects the failure and a measurement of what was kept.

## Approaches Tried

| Approach | What we learned |
|---|---|
| One DataNode, replication 1 (week 2) | Any DataNode loss makes data unreadable; acceptable only for a smoke test |
| Two DataNodes, `kill -9` of one, then `fsck` once the NameNode reported it dead (16 November) | Reads continued, but `fsck` still listed the dead node's replicas as live, which looked like a monitoring bug |
| The same test on Linux with timestamps from the NameNode log (23 November) | The node is reported dead when its heartbeat expires, but its replicas are removed only at the next periodic heartbeat check; the first `fsck` had run in between |
| Trusting Kafka's delivery acknowledgements | Proves that the broker accepted a message, not that a consumer can read back exactly what was sent |
| Caching a 106-million-row job in memory | It crashed after 6.7 hours (`OutOfMemoryError`): the work was lost, and only the hidden partial name kept the half-written output from looking like a result |

## Final Solution

**HDFS replication 2, tested by DataNode loss.** Canonical data is written with two replicas on two DataNodes and checked with `fsck`. The test on the k3s node (1 January canonical data, 3 blocks):

| Moment | Live DataNodes | Replicas per block | Under-replicated | Missing |
|---|---:|---:|---:|---:|
| before | 2 | 2 | 0 | 0 |
| `kill -9` of DataNode 2; Spark reads 235,713 of 235,713 rows | 2 (not yet detected) | 2 (stale) | 0 | 0 |
| NameNode removed the node, about 15 min later | 1 | 1 | 3 (100 %) | 0 |
| DataNode 2 restarted | 2 | 2 | 0 | 0 |

No block was lost and reads never stopped. An earlier run on fifteen two-port days read all 3,499,987 rows with one DataNode killed. With only two DataNodes, missing replicas cannot be recreated elsewhere until the node returns. A third DataNode would let the NameNode re-replicate on its own.

**Losing a whole machine (12 December, three machines, replication 3).** With one DataNode on each machine, every block had a copy on each of them. A worker VM was switched off while the batch engine was reading the three-day input from HDFS. Kubernetes marked the node NotReady 86 s after the switch-off was asked for, and Spark gave the lost tasks to the two other machines. The job finished with the single-machine `visits_sha256`, and `fsck` reported HEALTHY with 0 missing blocks. The same test with the worker cut off the network on a phone hotspot finished in 238 s, and the worker came back by itself. Both runs ended before HDFS declared the silent DataNode dead (10.5 min), so the NameNode never had to re-replicate. The remaining replicas served the reads ([multi-node guide](../deploy_multinode.md#three-machines-12-december-2026)).

The same day showed the opposite case. A fourth DataNode left on the main machine from the single-machine setup held the only replica of a small file written with replication 1 in week 2. Stopping it reported one missing block. We restarted it, raised the directory to replication 3, and only then removed it. Replication protects only what was written with it.

**Kafka: no loss, no duplicates, provable.**

- The producer is idempotent with `acks=all`, so a retried send cannot create a second copy or reorder a partition.
- Replay topics have unlimited retention. After a broker stop and start, all 236,213 messages were still retained.
- The diagnostic consumer reads back exactly the offset ranges the producer recorded and compares the count, the accounting and a SHA-256 digest of the sorted replay-ID multiset. Unit tests inject a lost message, a tampered message, a reordered partition, offsets removed by retention and failed deliveries, and each is reported as `FAIL`. On real data, 236,213 messages were sent, delivered and received with an equal digest, also on Kafka in k3s.
- Business duplicates are separated from transport duplicates. The 500 seeded retry copies carry new `replay_id`s but the same observation identity. The streaming engine counted exactly 500 duplicates and produced the same 370 visits as batch.

**Crash safety of writes.** Every dataset is built under a hidden `.partial` name with a `.staging` directory beside it, and it is renamed only after its manifest exists. Leftovers of a crashed run are removed at the next start, and existing outputs are never overwritten. A crash can waste work but cannot publish half a dataset.

**Disaster recovery: rebuild from pinned sources.** The only inputs that cannot be recomputed are the NOAA and USACE source files. They are pinned by SHA-256, but a new download is not guaranteed to match. The USACE layer downloaded on 15 November had different bytes and was refused (see [Lesson 1](lesson-data-ingestion.md)). The pinned snapshots must therefore be kept, and a new download is only a fallback that needs a review. Everything downstream is deterministic and can be rebuilt from them, with the time measured on one laptop:

- canonical data for fifteen days and every usable port: 1,273 s with `spark-prepare`;
- the fourteen-day batch artifact: 730 s;
- the replay topic: republished from the canonical data, with the sent and received counts checked.

A rebuilt batch artifact has the same `visits_sha256`, so recovery can be proven, not assumed. The 1 January two-port artifact gave `e9cd0334…` locally, on the VM and on the WSL laptop, and days 2–15 read from HDFS gave the same hash as from a local copy. MongoDB backup and restore are covered in [Lesson 12](lesson-fault-tolerance-mongodb.md). A copy of the source files on another machine is not covered. Today they sit on the same laptop as the services, so losing that laptop leaves only a new download, which may need a review.

## Key Takeaways

- Fault tolerance is a measured property. Inject the failure, then count what survived. The replica test turned "replication 2 is configured" into "235,713 of 235,713 rows readable with a DataNode killed".
- Know the detection delay of your failure detector. With default settings, HDFS took about 15 minutes to act on a silent DataNode. Kubernetes needed 40–90 s to mark a silent node NotReady, and Spark needed 120 s to drop a silent executor. Monitoring in between shows a stale picture.
- Acknowledgements are not end-to-end proof. Comparing what was sent with what can be read back (counts plus an identity digest) is cheap and catches loss, duplication and tampering.
- Make every step idempotent or atomic, so retries and restarts repair rather than corrupt.
- Not covered: Kafka broker replication (one broker) and NameNode high availability. The loss of a worker machine is covered on the three-machine cluster. The loss of the main machine, which runs the NameNode, k3s server, MongoDB and Kafka, is not.
