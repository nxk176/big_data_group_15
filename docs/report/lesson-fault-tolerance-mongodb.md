# Lesson: Fault Tolerance (MongoDB and serving)

Author: Nguyen Quang Huy (serving and analytics). Drafted by Nguyen Xuan Khai from the serving evidence. Evidence: [k3s deployment](../deploy_k3s.md#back-up-and-restore-mongodb), [serving and analytics guide](../serving_analytics_guide.md), [serving evidence](../serving_evidence.md). HDFS and Kafka are covered in the [data fault-tolerance lesson](lesson-fault-tolerance-hdfs-kafka.md).

## Problem Description

The serving layer must survive four kinds of failure without showing users a wrong or half-written result:

- a publisher that crashes in the middle of a batch import;
- two publishers that run at the same time;
- a streaming import retried after Spark rewrote a batch;
- loss of the database itself.

The lecturer's subtopics are failure recovery, replication, backup and disaster recovery. A batch import writes tens of thousands of visits: 20,487 for one all-port day and 276,691 for fourteen days. Overwriting the visible collection in place would show a mix of old and new visits while it runs, and a crash would leave that mix behind.

## Approaches Tried

| Approach | Trade-off and result |
|---|---|
| Overwrite the visible collection in place | Readers see a mix during the import, and a crash leaves it. Rejected in favour of immutable generations |
| Majority read and write concerns on a standalone MongoDB | Requested in every connection, but a standalone server has no replicas, so they add no redundancy |
| Detect a changed stream batch by file metadata only (inode, size, modification time) | Failed now and then in a test. A replaced marker could reuse an inode, and an in-place rewrite of the same size could keep the timestamp |
| Rely on the Kubernetes volume for durability | A pod replaced on the same volume kept all data. Losing the node or the volume loses everything |

## Final Solution

**Recovery from a crashed or competing publisher.** A batch is published as a new generation:

1. acquire a lease, which carries a fencing token;
2. mark the generation `loading`;
3. write visits and hourly aggregates;
4. verify the stored counts against the manifest;
5. mark the generation `complete`;
6. move the single `active` pointer with a compare-and-set, only if no newer token has moved it.

A crash at any step leaves the previous generation active. Rerunning the same import resumes idempotently, because document IDs are deterministic. `recover` marks abandoned `loading` generations `failed`. The real-MongoDB integration suite kills a publisher process and checks this recovery, and it also covers publication and provisional races (29 tests passed).

**Retried stream imports.** Every applied update directory gets a receipt with its content hash. On one real all-port day:

| Pass | Batches applied | Batches reused | Updates applied | Time |
|---|---:|---:|---:|---:|
| First | 49 | 0 | 323,353 | 350.9 s |
| Retry | 0 | 49 | 0 | 13.3 s |

A batch rewritten during the read now stays pending. The importer keeps the marker file open and compares the bytes of every part. A batch whose content changed after it was imported is reported as a conflict, never applied twice.

**Backup and restore (disaster recovery drill, 23 November, k3s).** `deploy/k3s/mongo-backup.py dump` writes, with the read account, a gzip BSON archive and a mode-600 manifest. The manifest holds the document count, a content hash and the indexes of every collection, checked before and after the dump. `restore` works in three steps:

1. it checks the archive's SHA-256 before touching the cluster;
2. it restores into a new `harbortrace_restore_*` database;
3. it succeeds only if every collection, index, option and the active generation match the manifest.

| Collection | Source | Restored |
|---|---:|---:|
| visits | 20,487 | 20,487 |
| provisional_visits | 6,755 | 6,755 |
| provisional_cohorts | 6,696 | 6,696 |
| aggregates | 2,605 | 2,605 |
| 5 other collections | 9 | 9 |
| **Total** | **36,552** | **36,552** |

All 9 content hashes and all 14 index definitions matched. A deliberately damaged archive was rejected before the cluster was contacted. Replacing the MongoDB pod on the same volume kept the full data.

**Disaster recovery plan.** The live database is never overwritten by a restore. After a verified restore, clients are pointed at the recovered database. If every backup is lost, the database can be rebuilt by re-importing the batch artifacts and the update directories: one all-port day takes about 1 s to publish and about 6 minutes for its updates. The artifacts themselves can be rebuilt from the pinned sources (see the data fault-tolerance lesson).

## Key Takeaways

- **Write new, then switch one pointer.** Immutable generations plus a compare-and-set make a crash or a race harmless: users see the old result or the new one, never a mix.
- **Fence the writer.** A lease alone is not enough when a slow writer wakes up late. The fencing token stops it from moving the pointer back.
- **Receipts turn retries into a cheap no-op.** A retry took 13.3 s instead of 350.9 s, and nothing was applied twice.
- **A backup counts only after a verified restore.** Counts, content hashes and indexes were compared, not just the exit code.
- **Limits.** MongoDB runs one replica, so there is no automatic failover and the majority concerns add no redundancy. Backups are manual: the data loss on failure is everything since the last dump. Backups are not yet copied off the node automatically.
