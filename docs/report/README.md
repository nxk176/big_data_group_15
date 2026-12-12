# HarborTrace report

IT4043E, Group 15. Members and the task split: [work split](../work.md).

The whole report as one document, with figures: [HarborTrace-report.pdf](HarborTrace-report.pdf). The sections below are its sources.

Read the sections in this order. The lessons follow the problems we met while building and running HarborTrace. Each has four parts: problem, approaches tried, final solution and takeaways.

## Sections

1. [Problem definition](01-problem-definition.md)
2. [Architecture and design](02-architecture.md)
3. [Implementation details](03-implementation.md)

## Lessons learned

| # | Lesson |
|---:|---|
| 1 | [Every source row accounted for](lesson-data-ingestion.md) |
| 2 | [The same visits, whatever the partitioning](lesson-spark-processing.md) |
| 3 | [Provisional visits from late and repeated messages](lesson-stream-processing.md) |
| 4 | [One store for each access pattern](lesson-data-storage.md) |
| 5 | [Four components, one Kubernetes node](lesson-system-integration.md) |
| 6 | [A stream 30 times slower than batch](lesson-performance-optimization.md) |
| 7 | [A driver that died after its last batch](lesson-monitoring-debugging.md) |
| 8 | [From two ports and one day to every port and fourteen days](lesson-scaling.md) |
| 9 | [Provisional visits that never went away](lesson-data-quality-testing.md) |
| 10 | [Who may write to MongoDB](lesson-security-governance.md) |
| 11 | [Losing a DataNode, a broker or a half-written file](lesson-fault-tolerance-hdfs-kafka.md) |
| 12 | [Never showing a half-published result](lesson-fault-tolerance-mongodb.md) |
| 13 | [Which ports behave alike, and how vessels move between them](lesson-advanced-analytics.md) |


## Appendix: topic coverage

Where each lesson topic of the assignment is discussed. The first lesson listed is the main one.

| Topic | Lessons |
|---|---|
| Data ingestion: sources, quality, late data, duplicates, versioning | 1, 3 |
| Data processing with Spark: job optimization, memory, partitions, cost-based optimization | 2, 6 |
| Stream processing: exactly-once, windowing, state, recovery | 3, 7 |
| Data storage: formats, partitioning, compression, hot/cold data | 4 |
| System integration: service discovery, error handling, circuit breaking, load balancing | 5 |
| Performance optimization: caching, query optimization, resources, bottlenecks | 6, 2 |
| Monitoring and debugging: metrics, alerts, logs, root cause | 7 |
| Scaling: horizontal and vertical, auto-scaling, resource planning, cost | 8 |
| Data quality and testing: validation, unit, integration and performance tests | 9, 1 |
| Security and governance: access control, encryption, audit, compliance | 10 |
| Fault tolerance: recovery, replication, backup, disaster recovery | 11, 12 |
| Advanced analytics: MLlib, GraphFrames, statistics, time series | 13 |

## Appendix: Spark skills required by the assignment

| Skill | Where it is shown | Evidence |
|---|---|---|
| Window functions, advanced aggregation, pivot and unpivot, custom aggregation | Lesson 13 | [analytics run](../evidence/analytics-2024-01-02_15.json) |
| Multi-stage transformations, chained operations, UDFs for business logic | Lessons 1, 2, 13 (visit state machine in `mapPartitions`, duration UDF) | `spark-plan.txt` of each batch artifact |
| Broadcast, sort-merge and multiple-join optimization | Lesson 13 | [join comparison](../evidence/joins-2024-01-02_15/results.json) |
| Partition pruning and bucketing | Lesson 6 | [plans and results](../evidence/storage-layout-2024-01-01_15/) |
| Caching and persistence, query optimization, execution plans | Lessons 2, 6 | physical plans saved with every artifact |
| Structured Streaming output modes (append, update, complete) | Lesson 3 | [output modes](../evidence/output-modes-2024-01-01/results.json) |
| Watermarking, late data, state management, exactly-once | Lesson 3 | [processing engine guide](../processing_engine.md) |
| MLlib, GraphFrames, statistics and time series | Lesson 13 | [analytics run](../evidence/analytics-2024-01-02_15.json) |
