# HarborTrace report

IT4043E, Group 15. Members and the task split: [work split](../work.md).

The whole report as one document, with figures: [HarborTrace-report.pdf](HarborTrace-report.pdf). The sections below are its sources.

Read the sections in this order. There is one lesson for each of the eleven topics of the assignment, named after the problem we met. Each has four parts: problem description, approaches tried, final solution and key takeaways.

## Sections

1. [Problem definition](01-problem-definition.md)
2. [Architecture and design](02-architecture.md)
3. [Implementation details](03-implementation.md)

## Lessons learned

| # | Topic | Lesson |
|---:|---|---|
| 1 | Data Ingestion | [Every source row accounted for](lesson-data-ingestion.md) |
| 2 | Data Processing with Spark | [The same visits, whatever the partitioning](lesson-spark-processing.md) |
| 3 | Stream Processing | [Provisional visits from late and repeated messages](lesson-stream-processing.md) |
| 4 | Data Storage | [One store for each access pattern](lesson-data-storage.md) |
| 5 | System Integration | [Components that meet on Kubernetes](lesson-system-integration.md) |
| 6 | Performance Optimization | [A stream 30 times slower than batch](lesson-performance-optimization.md) |
| 7 | Monitoring & Debugging | [A driver that died after its last batch](lesson-monitoring-debugging.md) |
| 8 | Scaling | [From two ports and one day to every port and a month](lesson-scaling.md) |
| 9 | Data Quality & Testing | [Provisional visits that never went away](lesson-data-quality-testing.md) |
| 10 | Security & Governance | [Who may write to MongoDB](lesson-security-governance.md) |
| 11 | Fault Tolerance | [Losing a machine, a broker or a half-written result](lesson-fault-tolerance.md) |

## Appendix: Spark skills required by the assignment

| Skill | Where it is shown | Evidence |
|---|---|---|
| Window functions, advanced aggregation, pivot and unpivot, custom aggregation | Section 3.5 | [analytics run](../evidence/analytics-2024-01-02_15.json) |
| Multi-stage transformations, chained operations, UDFs for business logic | Lessons 1, 2 and Section 3.5 (visit state machine in `mapPartitions`, duration UDF) | `spark-plan.txt` of each batch artifact |
| Broadcast, sort-merge and multiple-join optimization | Section 3.5 | [join comparison](../evidence/joins-2024-01-02_15/results.json) |
| Partition pruning and bucketing | Lesson 6 | [plans and results](../evidence/storage-layout-2024-01-01_15/) |
| Caching and persistence, query optimization, execution plans | Lessons 2, 6 | physical plans saved with every artifact |
| Structured Streaming output modes (append, update, complete) | Lesson 3 | [output modes](../evidence/output-modes-2024-01-01/results.json) |
| Watermarking, late data, state management, exactly-once | Lesson 3 | [processing engine guide](../processing_engine.md) |
| MLlib, GraphFrames, statistics and time series | Section 3.5 | [analytics run](../evidence/analytics-2024-01-02_15.json) |
