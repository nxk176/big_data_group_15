# Lesson 11: Losing a machine, a broker or a half-written result

Topic: Fault Tolerance. Evidence: [k3s deployment](../deploy_k3s.md#losing-a-datanode), [multi-node guide](../deploy_multinode.md#three-machines-12-december-2026), [serving evidence](../serving_evidence.md).

## Problem Description

- **Context.** The system must survive the failures a small cluster actually sees: a DataNode or a whole worker machine disappears during a job, the Kafka broker restarts, a producer retries a send, a job or a publisher crashes halfway, or the database itself is lost.
- **Challenges.** Each failure must leave no lost data, no silent duplicate and no half-written result visible to users. We wanted evidence for each case: a test that injects the failure and a measurement of what was kept.
- **System impact.** A batch import writes tens of thousands of visits (20,487 for one all-port day). Overwriting the visible collection in place would show a mix of old and new visits, and a crash would leave that mix behind.

## Approaches Tried

| Approach | What we learned |
|---|---|
| One DataNode, replication 1 | Any DataNode loss makes data unreadable |
| Two DataNodes, one killed during a read | Reads continued, but the NameNode noticed the loss only about 15 minutes later, and the missing copy could not be recreated without a third node |
| Trusting Kafka's delivery acknowledgements | They prove the broker accepted a message, not that a consumer can read back exactly what was sent |
| Overwriting the visible MongoDB collection in place | Readers see a mix during the import; rejected in favour of immutable generations |

## Final Solution

**Losing a machine (12 December, three machines, replication 3).** Each machine runs one DataNode, so every block has a copy on every machine.

| Failure injected during a batch job | Result |
|---|---|
| Executor on a worker killed while it held tasks | Failed tasks rescheduled on the other machines; done at 36 s, same hash |
| Worker VM switched off (three-day job) | Node NotReady at 103 s; done at 547 s; same hash `9f05c24f…`; `fsck` HEALTHY, 0 missing blocks |
| Worker cut off the network (phone hotspot) | Done at 238 s; the worker came back by itself |
| DataNode killed during a read (two DataNodes, earlier) | Spark read 235,713 of 235,713 rows; no block lost |

The runs ended before HDFS declared the silent DataNode dead (10.5 min), so the remaining replicas served every read.

**Kafka: no loss and no duplicates, checked.** The producer is idempotent with `acks=all`, so a retried send cannot create a second copy. Replay topics have unlimited retention. A diagnostic consumer reads back exactly the recorded offset ranges and compares the count and a SHA-256 digest of all replay IDs. On a real day, 236,213 messages were sent, delivered and received with an equal digest, also after a broker stop and start. The 500 seeded retry copies keep their observation identity, so the stream counted exactly 500 duplicates and produced the same 370 visits as batch.

**Crash safety of writes.** Every dataset is built under a hidden `.partial` name and renamed only after its manifest exists, so a crash can waste work but cannot publish half a dataset.

**Never showing a half-published result.** A batch is published to MongoDB as a new generation: acquire a lease with a fencing token, mark the generation `loading`, write visits and aggregates, verify the stored counts against the manifest, mark it `complete`, and move the single `active` pointer with a compare-and-set. A crash at any step leaves the previous generation active, and a rerun resumes idempotently because document IDs are deterministic. The real-MongoDB suite kills a publisher process and checks this recovery (29 tests passed). Stream imports leave a receipt per batch directory: a retry of one real day reused all 49 receipts in 13.3 s instead of 350.9 s and applied nothing twice.

**Backup and disaster recovery.** `mongo-backup.py dump` writes a compressed BSON archive and a manifest of counts, content hashes and indexes. `restore` checks the archive hash first and restores into a new database. The drill of 23 November restored all 36,552 documents, and all 9 content hashes and 14 index definitions matched; a damaged archive was rejected before the cluster was contacted. If every backup is lost, MongoDB can be rebuilt from the batch artifacts. These can be rebuilt from the pinned sources (fifteen days of preparation in 1,273 s, the 14-day batch in 730 s) with the same `visits_sha256`.

## Key Takeaways

- **Failure recovery.** Fault tolerance is a measured property. Inject the failure, then count what survived and compare the hash.
- **Replication.** Replication protects only what was written with it, and every failure detector has a delay: Kubernetes needed 40–90 s for a silent node, Spark 120 s for a silent executor, and HDFS 10.5 min for a silent DataNode.
- **Backup.** A backup counts only after a verified restore of counts, content hashes and indexes.
- **Best practice.** Write new, then switch one pointer, and fence the writer. Users see the old result or the new one, never a mix.
- **Limits.** The main machine runs the NameNode, the k3s server, MongoDB and Kafka, and its loss was not tested. MongoDB and Kafka run one replica each, and backups are manual and not yet copied off the node automatically.
