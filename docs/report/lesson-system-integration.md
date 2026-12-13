# Lesson 5: Components that meet on Kubernetes

Topic: System Integration. Evidence: [k3s deployment](../deploy_k3s.md), [multi-node guide](../deploy_multinode.md), [data and infrastructure guide](../data_infrastructure.md).

## Problem Description

- **Context.** Four separately developed parts run on different runtimes: preparation (Python and Spark), the processing engine (Spark batch and Structured Streaming), transport and storage (Kafka and HDFS), and serving (MongoDB and a dashboard). They had to work together on laptops first, then on k3s, where every Spark job runs as pods.
- **Challenges.** Each process must find MongoDB, Kafka, HDFS and the Spark driver, both from pods and from programs on the node. Errors at a boundary must be visible, a caller must not wait forever on a failed dependency, and work must be spread over partitions and executors.
- **System impact.** Most defects were invisible until the parts ran together.

## Approaches Tried

Bringing the parts together on k3s failed at nine boundaries. Each was fixed and recorded in the deployment guide.

| Failure | Cause | Fix |
|---|---|---|
| `spark-submit` rejected the kubeconfig | Spark's Kubernetes client cannot read k3s's EC keys | submit with a two-hour token of a `spark` service account |
| Local paths became HDFS paths | `HADOOP_CONF_DIR` was shipped into the pods | do not ship it; name HDFS with `hdfs://` URIs |
| Executors stayed Pending or hit `FetchFailedException` | host networking shared ports and the node address | fixed driver ports; `spark.shuffle.readHostLocalDisk=false` |
| Executors could not write their files | they downloaded into the checkout | executors work in `/tmp` |
| `git` and the Kafka connector missing in the pods; Java path wrong on ARM | the Spark image differs from the laptop | the launcher passes the revision; `--packages` at submission; Java 17 detected per architecture |
| `NOT_LEADER_FOR_PARTITION` after topic creation | the consumer's metadata predated the topic | wait for leaders and retry transient errors |

## Final Solution

**Service discovery.** Pods use Kubernetes DNS names, such as `mongodb.harbortrace.svc.cluster.local:27017` and `kafka.harbortrace.svc.cluster.local:9092`, and a headless service per Spark driver. Programs on the node use fixed node ports (`:30017`, `:30092`, `:30050`). Kafka advertises an `INTERNAL` listener for pods and an `EXTERNAL` one for the node, because a client connects to whatever address the broker advertises. On the three-machine cluster, machines reach each other through fixed Tailscale addresses, and HDFS listens on the node address.

**Error handling.** Every boundary validates and reports instead of guessing. The diagnostic consumer reports lost, altered or reordered messages as `FAIL` with reasons. Outputs are published by rename only when complete, so a crash leaves nothing that looks valid. Transient failures are retried with backoff (downloads, Kafka sends with an idempotent producer, Kafka metadata).

**Circuit breaking.** There is no circuit-breaker library. Callers fail fast with bounded timeouts (MongoDB server selection 5 s, Kafka verification 60 s, HDFS safe-mode wait 40 s), and readiness probes take a failing pod out of its service until it recovers.

**Load balancing.** Kafka spreads replay messages over 4 partitions by MMSI with the Java-compatible murmur2 partitioner: 54,961 / 67,039 / 49,315 / 64,898 messages (largest over smallest 1.36). Spark spreads tasks over executor pods on up to three machines.

**Result.** On k3s, from an empty node: NOAA day → Spark preparation pods → HDFS → engine batch pods (370 visits, the same SHA-256 as locally) → MongoDB → dashboard; and replay → Kafka on k3s (236,213 sent = received) → streaming pods (0 unexplained differences from batch) → MongoDB.

## Key Takeaways

- **Service discovery.** It is about the address a component *advertises*, not only where it listens (Kafka listeners, the Spark driver service, HDFS DataNodes).
- **Error handling.** Fail loudly with a reason. An explicit `FAIL: received 7 of 8 delivered messages` is worth more than a silent partial result.
- **Retries.** Idempotent operations (replay IDs, the idempotent producer, update receipts, immutable outputs) turn retries from a risk into a recovery mechanism.
- **Recommendation.** Run the whole pipeline end to end early. Most integration defects were environmental (networks, paths, users, classpaths), not algorithmic.
- **Limits.** No circuit breaker was implemented, and every service runs one replica, so load balancing across service replicas was not exercised.
