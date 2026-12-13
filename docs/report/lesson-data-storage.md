# Lesson 4: One store for each access pattern

Topic: Data Storage. Evidence: [data and infrastructure guide](../data_infrastructure.md), [k3s deployment](../deploy_k3s.md).

## Problem Description

- **Context.** The pipeline stores four kinds of data: source snapshots (227 MB per day), canonical observations (15.6 GB for fifteen days, all ports), replay messages (about 640 bytes each as JSON) and serving data (thousands of documents).
- **Challenges.** Large files must be distributed and replicated, date-range scans must stay selective, sources must never change silently, the replay must be retained for restarts, and results must be queryable. All of it had to fit one laptop first and a cluster later.
- **System impact.** A silent write error or an under-replicated file would surface only when a node is lost.

## Approaches Tried

| Approach | Outcome |
|---|---|
| HDFS with one DataNode and replication 1 | Worked, but gave no protection against any disk or process failure |
| `hdfs dfs -put` and trusting the exit code | The first smoke test on macOS read back different bytes: a Hadoop warning was mixed into `hdfs dfs -cat` |
| Spark writing with `--replication 2` | Files received replication 3 (a cached client ignored the setting); only `fsck` showed it |
| JSON Lines for canonical data | Readable, but the two-port day is 151 MB as JSON against 34 MB as Snappy Parquet |

## Final Solution

- **Formats and compression.** Canonical data is Parquet with Snappy (about 150 bytes per observation). The replay is JSON Lines, the contract format Kafka carries, compressed with LZ4 on the wire. Sources stay in the provider's GeoParquet.
- **Partitioning.** All-port partitions (`day=YYYY-MM-DD`) hold 5.7–7.4 million rows per day. In a separate two-port test, 3,264,274 observations over 14 days produced 5,081 visits. HDFS and local reads gave the same output hash and similar run times (about 231 s).
- **Replication.** On one machine HDFS ran two DataNodes with replication 2. On the three-machine cluster each machine runs one DataNode and files have replication 3, so every block exists on every machine. A job waits until `fsck` reports no under-replicated block, and every published file is read back and compared by SHA-256.
- **Immutability.** Datasets are written under a hidden partial name and published by rename after their manifest exists. HDFS paths are content-addressed (`<name>-<first 16 hex of SHA-256>`), so an identical file is reused and a different file at the same path is refused.
- **Retention.** Replay topics use `retention.ms=-1`, because batch reconciliation and streaming restarts rely on them. After a broker stop and start, all 236,213 messages were still there.
- **Serving.** MongoDB 7 with authentication stores batch results as immutable generations, one active at a time (Lesson 11).

## Key Takeaways

- **Storage formats and compression.** Columnar Parquet stored the same observations in about a quarter of the JSON size.
- **Partitioning.** Partition by the key readers filter on. Day partitions let the engine read fourteen of fifteen days without touching the rest (pruning is measured in Lesson 6).
- **Hot, warm and cold data.** Hot data is the active MongoDB generation and the current Kafka topic. Warm data is the canonical day partitions in HDFS. Cold data is the pinned source snapshots, kept for reproduction. There is no tiering to cheaper storage beyond this separation.
- **Best practice.** Verify storage by reading it back, and check replication where it is applied: a configured factor is not always the factor the files received.
- **Limits.** MongoDB and Kafka run one replica each.
