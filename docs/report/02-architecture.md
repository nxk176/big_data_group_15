# 2. Architecture and Design

## 2.1 Overall architecture: Lambda

HarborTrace uses a **Lambda architecture**. Both layers read the same canonical observations and apply the same visit rules (`visits.py`, rule version recorded in every output):

- The **batch layer** reconstructs complete visits from all stored data. It is the authority.
- The **speed layer** keeps a provisional view while replay messages arrive.
- The **serving layer** shows the newest complete batch generation, plus the provisional visits that no batch visit has replaced yet.

```mermaid
flowchart LR
  subgraph Sources
    N[NOAA AIS GeoParquet<br/>one file per day]
    U[USACE port polygons<br/>pinned snapshot]
  end
  subgraph Ingestion["Data and infrastructure"]
    P[Spark preparation<br/>validate, assign port,<br/>deduplicate, quarantine]
    R[Replay generator<br/>replay_id, retry copies]
  end
  H[(HDFS<br/>canonical Parquet day=...<br/>replication 3)]
  K[(Kafka topic<br/>4 partitions, key mmsi)]
  subgraph Engine["Processing engine"]
    B[Spark batch<br/>repartition by mmsi,<br/>sort, visit state machine]
    S[Spark Structured Streaming<br/>watermark 10 min,<br/>per-vessel state]
  end
  subgraph Serving["Serving and analytics"]
    G[(MongoDB<br/>generations + provisional)]
    D[Dashboard<br/>read-only user]
    A[Spark analytics<br/>MLlib, GraphFrames]
  end
  N --> P
  U --> P
  P --> H
  H --> R --> K
  H --> B -->|completed-batch artifact| G
  K --> S -->|provisional updates| G
  G --> D
  B -->|artifact| A
```

**Why Lambda rather than Kappa.** A Kappa design has one streaming path and gets history by replaying the whole log through it. We measured both paths on the same data:

| Measure | Batch | Streaming |
|---|---|---|
| 14 days, 368 ports, one laptop | 730 s | about 1 h 46 min |
| Observations later than the watermark | used | dropped and counted (`late`) |
| Output | one immutable artifact, the same SHA-256 for the same input | an append-only series of updates |

Rebuilding history through the stream costs about 8.7 times more than the batch run. Completeness matters as much as cost. In the late-arrival experiment, a short watermark lost under 2% of the messages, yet this damaged more than half of one day's visits, and the batch layer restores them from the retained input. The usual price of Lambda is two codebases. HarborTrace avoids it because the streaming machine (`StreamMachine`) is the batch `VisitMachine` with saveable state. Since the two paths share the rules and the code, they can differ only in how complete their input is. We checked this difference and found 0 unexplained differences on 276,691 visits.

## 2.2 Components and their roles

| Component | Technology | Role |
|---|---|---|
| Source snapshots | NOAA GeoParquet, USACE GeoJSON, SHA-256 manifest | Immutable, checksummed inputs. A changed provider file is refused until reviewed |
| Preparation | Spark (`spark_prepare.py`), Shapely STRtree | Validation, port assignment with uncertainty flags, duplicate and conflict resolution, quarantine with reasons, row accounting |
| Distributed storage | HDFS 3.5.0: 2 DataNodes and replication 2 on one machine; 3 DataNodes (one per machine) and replication 3 on the cluster | Day-partitioned canonical Parquet (`day=YYYY-MM-DD`), verified readback and `fsck` placement |
| Message queue | Kafka 4.1.2 (KRaft), idempotent producer, `acks=all` | Seeded replay keyed by `mmsi` (one vessel, one partition, order kept); sent against received accounting by offset |
| Batch engine | Spark 3.5.7 (`engine.py`) | Completed-batch artifact: `visits.jsonl`, manifest, physical plan, published by rename, never overwritten |
| Streaming engine | Spark Structured Streaming (`streaming.py`, `stream_state.py`) | Provisional updates per vessel cohort `(cohort_id, seq)`, checkpointed offsets and state, per-batch metrics |
| Engine monitoring | `monitoring.py`, `engine_monitor.py` | Progress, threshold alerts, Kafka lag and log summary from checkpoint and metrics files |
| Serving store | MongoDB 7 with authentication | Immutable generations (`loading` → `complete` → active pointer, lease with fencing token), provisional cohorts, audit log |
| Update importer | `update_import.py` | Applies stream update directories in order, idempotently, with a receipt per batch |
| Dashboard | WSGI app (`dashboard/app.py`, `station.py`) with a read-only MongoDB user | Pipeline page with harbor map and port atlas (`/`); filtered visit records, hourly chart, provisional section and uncertainty (`/results`); `/healthz` and `/metrics` |
| Analytics | Spark SQL, MLlib, GraphFrames (`analytics.py`) | Window functions, pivot/unpivot, UDF, join strategies, time series, KMeans on port profiles, port-transition graph |
| Orchestration | k3s (Kubernetes): a main node and worker machines joined over Tailscale | Runs MongoDB, Kafka, the dashboard and every Spark job as pods |

## 2.3 Data flow

Every boundary is a versioned contract (`1.0`, [data contracts](../history/week03_contracts.md)). Its producer validates it before writing, and its consumer validates it again before use.

| Step | Producer → consumer | Format | Guarantee at the boundary |
|---|---|---|---|
| 1 | Source → preparation | GeoParquet, GeoJSON | SHA-256 pinned. Every row ends as canonical, invalid, duplicate, conflict or outside the region, and the counts add up to the source |
| 2 | Preparation → HDFS | Parquet partitioned by `day=`, `_manifest.json` | Published by rename; replicas checked with `fsck` |
| 3 | HDFS → batch engine | Canonical observations, explicit schema | The run stops before writing if an identity or a time is missing |
| 4 | Batch engine → serving | `visits.jsonl` + `manifest.json` (`visits_sha256`, counts) | Directory named only after the manifest is written. Serving checks every field and the hash before any database write |
| 5 | HDFS copy → Kafka | Replay messages (canonical fields + `replay_id`, `copy_index`, `ingested_at`) | Idempotent producer. Sent and received counts and the replay-ID digest are compared by offset |
| 6 | Kafka → streaming engine | Same messages | Offsets of each microbatch are checkpointed before it runs |
| 7 | Streaming engine → serving | `updates/batch=<n>/` with `(cohort_id, seq)` updates, `_SUCCESS` | At-least-once files. The importer applies each key once and keeps a receipt per batch |
| 8 | MongoDB → dashboard | Active generation + provisional cohorts | One generation per request, so a page never mixes two |

**Reconciliation.** Normally both paths give a visit the same `visit_id`, a hash of vessel, port, first inside observation and rule version. The reader does not rely on it, however. A batch visit takes priority over a provisional visit of the same vessel at the same port whenever their inside intervals intersect (first to last inside observation, ends included). The provisional visit is then hidden, so the dashboard does not count the visit twice. This also holds when late data moved the first observation and so changed the `visit_id`. A provisional visit that no batch visit intersects stays visible, whichever days or ports the batch read, and the stored snapshots are kept for audit. In the 3 December end-to-end run, the 222 cohorts held 2,276 stored provisional records, and none was visible after the 370-visit batch generation was activated.

## 2.4 Component interaction

```mermaid
sequenceDiagram
  participant Prep as Preparation (Spark)
  participant HDFS
  participant Kafka
  participant Batch as Batch engine
  participant Stream as Streaming engine
  participant Imp as Importer
  participant Mongo as MongoDB
  participant Dash as Dashboard
  Prep->>HDFS: canonical day=... (replication 3), manifest
  HDFS->>Kafka: replay messages (key mmsi, acks=all)
  loop every microbatch
    Kafka->>Stream: offsets n..m (checkpointed first)
    Stream->>Stream: per-vessel state, watermark
    Stream-->>Imp: updates/batch=k, _SUCCESS
    Imp->>Mongo: apply (cohort_id, seq) once, receipt
  end
  HDFS->>Batch: all observations of the period
  Batch-->>Imp: artifact (visits.jsonl, manifest, SHA-256)
  Imp->>Mongo: generation loading -> complete
  Imp->>Mongo: compare-and-set active pointer (fencing token)
  Dash->>Mongo: read active generation once per request
  Dash->>Mongo: read provisional cohorts
```

## 2.5 Deployment view

```text
one machine: Windows 11 + WSL 2 Ubuntu 24.04 (demo laptop) or an Ubuntu VM
├── native   HDFS NameNode 127.0.0.1:9000, DataNodes :9866 and :9876 (replication 2)
└── k3s      namespace harbortrace
     ├── mongodb-0    MongoDB 7, authentication         127.0.0.1:30017
     ├── kafka-0      Kafka 4.1.2, KRaft                127.0.0.1:30092 | kafka.harbortrace.svc:9092
     ├── dashboard    read-only MongoDB user            127.0.0.1:30050
     └── Spark pods   driver + executors per job (spark-submit --master k8s://, hostNetwork)
```

With several machines (section 3.3), the main machine keeps everything above but runs one DataNode instead of two, and each worker adds a k3s agent and one HDFS DataNode: three DataNodes and replication 3 on three machines. Workers are tainted, so only Spark executors run there:

```text
worker machine: Ubuntu 24.04 VM (Lima or Multipass) on a teammate's Mac, joined over Tailscale
├── native   HDFS DataNode, registered with the main NameNode
└── k3s      agent, label harbortrace.io/role=worker, taint harbortrace.io/worker:NoSchedule
     └── Spark executor pods of jobs run with HARBORTRACE_SPARK_NODES=all
```

Only official images are used, and pods read the checkout through a `hostPath` mount. The [k3s guide](../deploy_k3s.md) gives the design decisions (host networking, fixed driver ports, a least-privilege service account) and the steps from an empty machine.
