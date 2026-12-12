# HarborTrace data and infrastructure: presentation draft

Prepared: 3 December 2026. The final deck replaces this draft; it is kept as the source of the data and infrastructure slides.

This Markdown source provides four slides on data and infrastructure for the team deck. Each slide has the text to show, a suggested figure and speaker notes for about one minute. The numbers come from the [data and infrastructure guide](data_infrastructure.md), the [k3s deployment guide](deploy_k3s.md) and the [lessons](report/).

## Slide 1: From NOAA files to canonical observations

- One NOAA day: 7,293,408 AIS positions, 227 MB GeoParquet. USACE layer: 370 port polygons, 368 usable.
- Each row is validated, given stable identities, assigned to a port, deduplicated, or quarantined with a reason.
- Every source row is accounted for. Fifteen days, all ports: 106,206,861 = 105,953,905 canonical + 3,036 duplicates + 530 conflicts + 249,390 outside the region.
- Spark preparation equals the Python reference row for row and runs in 26.5 s instead of 268 s. Fifteen days take 21 min.

Figure: the pipeline from NOAA and USACE files through validation, port assignment and deduplication to canonical Parquet and the quarantine.

Speaker notes:

Our input is the public NOAA AIS archive, which gives vessel positions for the whole United States, and the USACE port boundaries. Before the engine can find visits, every position must be clean and must have an identity. `source_record_id` names the source row and `logical_id` names the observation, so a rerun or a replay never invents a new position. Port assignment uses an STRtree spatial index, which is 170 times faster than testing every polygon and gives the same answer. Identical positions are kept once. Positions that disagree for the same vessel and time are rejected, because we cannot know which one is right. The accounting equation shows that no row is lost without a reason. The first fifteen-day run cached everything in memory and failed after 6.7 hours. Writing intermediate results to Parquet brought it down to 21 minutes.

## Slide 2: Distributed storage on HDFS

- HDFS 3.5.0: one NameNode and two DataNodes, replication 2.
- Canonical data is split into `day=YYYY-MM-DD` partitions: 15 days, 15.6 GB, 135 blocks, each on both DataNodes.
- Every write is read back and compared by SHA-256, and `fsck` shows where each replica is.
- DataNode killed during a read: Spark read all 235,713 rows, and no block was lost.

| Moment | Live DataNodes | Under-replicated blocks | Missing blocks |
|---|---:|---:|---:|
| before | 2 | 0 | 0 |
| about 15 min after the kill | 1 | 3 of 3 | 0 |
| DataNode restarted | 2 | 0 | 0 |

Speaker notes:

The batch engine reads a range of days, so we partition by day and Spark reads only the days it needs. The engine read fourteen days straight from HDFS and produced the same 5,081 visits, with the same hash, as from a local copy. We do not trust a configuration value. Our first Spark write asked for two replicas and got three, and only `fsck` showed it. For fault tolerance we killed one DataNode while Spark was reading, and every row was still returned. The NameNode needs about 15 minutes to notice a silent node, so a monitor shows an old picture in the meantime. With only two DataNodes, the missing copy comes back when the node returns. A third node would let HDFS copy it again by itself.

## Slide 3: Kafka replay you can verify

- Kafka 4.1.2 (KRaft), 4 partitions, key `mmsi`: all messages of one vessel go to one partition, in order.
- Idempotent producer with `acks=all`: a retried send cannot create a second copy.
- A diagnostic consumer reads the recorded offset ranges back and compares the counts and a SHA-256 digest of all replay IDs.
- One real day: 236,213 messages at about 69,000 per second; sent = received, also after a broker restart and on k3s.

Figure: producer → 4 partitions (54,961 / 67,039 / 49,315 / 64,898 messages) → consumer check (count, digest, wrong key, lost, foreign).

Speaker notes:

The streaming engine needs each vessel's positions in order, and Kafka keeps order only inside a partition, so the key is the MMSI. We use the same murmur2 partitioner as Java clients, so any producer sends a vessel to the same partition. A delivery acknowledgement only says that the broker accepted a message. To show that nothing was lost, duplicated or changed, we read the topic back and compare it with what was sent. Unit tests remove, alter or reorder a message, and each case is reported as a failure. The 500 deliberate retry copies keep their observation identity, so the streaming engine counted exactly 500 duplicates and found the same 370 visits as the batch engine.

## Slide 4: The whole pipeline on Kubernetes (k3s)

- On k3s: MongoDB with three users (admin, writer, reader), Kafka, the dashboard, and every Spark job as driver and executor pods (`spark-submit --master k8s://`).
- From an empty node: NOAA day → preparation pods → HDFS (2 replicas) → batch engine pods (370 visits, same SHA-256 as locally) → MongoDB → dashboard.
- Streaming path: replay → Kafka on k3s → streaming pods → 370 provisional visits, 0 unexplained differences from batch.
- The same pipeline was run on the Ubuntu VM (arm64) and on the WSL2 demo laptop (x86_64) with the same result.

Figure: the dashboard screenshot on k3s (`images/dashboard-k3s-2024-01-01.png`) or a diagram of the namespace with its pods and node ports.

Speaker notes:

k3s is a light Kubernetes distribution for one machine. It restarts failed pods, keeps passwords in a Secret, and runs every Spark job as pods that end when the job ends. The work was in the boundaries between components, not in the algorithms. Nine problems appeared only on Kubernetes: the kubeconfig key format, local paths that became HDFS paths, executor ports, shuffle files, write permissions, a missing git, the Kafka connector, the Java path on ARM, and topic metadata. Each one is fixed and written down in the deployment guide. The limit is one node. Kubernetes restarts services, but if the machine fails, everything stops. This is not high availability.
