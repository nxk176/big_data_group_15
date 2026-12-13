# 3. Implementation Details

## 3.1 Source code with documentation

Repository: <https://github.com/nxk176/big_data_group_15>. It holds about 10,900 tracked lines of Python, shell and Kubernetes YAML. Every component has a guide with its design, commands, measured results and limits.

| Component | Main modules | Entry scripts | Guide |
|---|---|---|---|
| Data and infrastructure | `ingest.py`, `quality.py`, `spatial.py`, `spark_prepare.py`, `replay.py`, `kafka_replay.py`, `hdfs.py` | `scripts/data_storage.py`, `scripts/ingestion_check.py` | [data and infrastructure](../data_infrastructure.md), [services quickstart](../services_quickstart.md) |
| Processing engine | `visits.py`, `engine.py`, `stream_state.py`, `streaming.py`, `monitoring.py` | `scripts/engine_batch.py`, `engine_stream.py`, `engine_experiments.py`, `engine_monitor.py` | [processing engine](../processing_engine.md) |
| Serving and analytics | `serving.py`, `update_import.py`, `analytics.py`, `dashboard/app.py` | `scripts/serving_import.py`, `serve_dashboard.py`, `analytics_run.py` | [serving and analytics](../serving_analytics_guide.md), [evidence](../serving_evidence.md) |
| Shared contracts | `contracts.py`, `config.py` | – | [data contracts](../history/week03_contracts.md), [visit decision table](../visit_decision_table.md) |
| Deployment | `deploy/native/` (HDFS and Kafka scripts), `deploy/k3s/` (install, manifests, `spark-submit.sh`) | `scripts/demo_end_to_end.sh` | [k3s deployment](../deploy_k3s.md) |

**Tests.** There are 26 test modules: unit tests per component and integration tests against a real MongoDB server. Fixtures are labelled synthetic cases plus a committed real AIS excerpt. On 12 December 2026, on the code of this report, `PYTHONPATH=src:. python -m pytest -q` gave **298 passed, 32 skipped, 0 failed** (330 collected). The 32 skipped tests need a running MongoDB, HDFS or Kafka service and are run separately against those services ([Lesson 9](lesson-data-quality-testing.md)).

Real-data results are recorded in the guides, with dates, input hashes and commands.

**Code provenance.** Development used AI coding assistants (Codex and Claude Code). Every change was reviewed and tested before it was merged, and the group can explain each part. A local prototype existed before the first commit; commit dates record reviewed changes, not when code was first written.

## 3.2 Environment-specific configuration

| Item | Version or value |
|---|---|
| OS | Windows 11 + WSL 2 Ubuntu 24.04 (demo laptop, 7.8 GB for WSL); Ubuntu 24.04 VM on macOS (Lima) as a second environment |
| Languages and runtimes | Python 3.12 (3.10 inside the Spark image), Java 17 |
| Spark | PySpark 3.5.7; Kafka connector `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7` |
| Storage and messaging | Hadoop 3.5.0 (HDFS); Kafka 4.1.2 in KRaft mode; MongoDB 7.0.48 |
| Kubernetes | k3s v1.37.2+k3s1; official images `mongo:7.0.48`, `apache/kafka:4.1.2`, `python:3.12-slim-bookworm`, `apache/spark:3.5.7-scala2.12-java17-python3-ubuntu` |
| Python packages (pinned) | `pyarrow==17.0.0`, `shapely==2.0.6`, `pandas==2.2.3`, `numpy==2.1.3`, `pymongo==4.10.1`, `confluent-kafka==2.6.1`, `requests==2.32.3`, `pytest==8.3.3`, `mongomock==4.3.0` |

Configuration is passed by environment variables and command-line flags, never hard-coded:

| Setting | Where | Purpose |
|---|---|---|
| `HARBORTRACE_DATA_DIR`, `HARBORTRACE_RUNTIME_DIR`, `HDFS_URI`, `JAVA_HOME` | `deploy/native/env.sh` | HDFS and Kafka data, runtime and address; Java 17 detected on amd64 and arm64 |
| `HARBORTRACE_MONGO_URI`, `HARBORTRACE_MONGO_READER_URI`, `HARBORTRACE_KAFKA_BOOTSTRAP` | `data/k3s/credentials.env` (mode 600, generated once, never committed) | Writer and reader MongoDB users, Kafka address |
| `SPARK_EXECUTORS`, `SPARK_EXECUTOR_CORES`, `SPARK_EXECUTOR_MEMORY`, `SPARK_DRIVER_MEMORY`, `SPARK_PACKAGES` | `deploy/k3s/spark-submit.sh` | Spark resources on Kubernetes |
| `--master`, `--partitions`, `--driver-memory`, `--state-store`, `--conf KEY=VALUE` | engine scripts | `local[n]`, standalone, or `submit` (master chosen by `spark-submit`); partitions; RocksDB or default state store |
| `--lateness-minutes` (10), `--max-buffer` (5,000), `--max-per-trigger` | `engine_stream.py` | Watermark, per-vessel buffer cap, files or Kafka offsets per microbatch |
| `SPARK_LOCAL_DIRS` | shell | Spark shuffle files on a drive with free space (25–30 GB per 14-day shuffle) |
| `.wslconfig`: `networkingMode=mirrored`; `/etc/wsl.conf`: `systemd=true` | Windows, WSL | systemd for k3s. Mirrored networking breaks pod egress, so packages for the Spark image are installed from the node |

## 3.3 Deployment strategy

Deployment first targeted **Kubernetes on one node** (k3s). One node already uses the same objects as a multi-node cluster (pods, services, secrets, volumes, a scheduler that launches Spark executors). It also ran on the one laptop we had, without buying cloud resources. Deployment is scripted from an empty machine:

1. `deploy/k3s/install-k3s.sh` installs k3s and copies the kubeconfig.
2. `deploy/native/hdfs-install.sh` and `HARBORTRACE_DATANODES=2 deploy/native/hdfs-start.sh --init-empty` start HDFS with two DataNodes. HDFS runs natively, because its DataNodes register by address and must be reachable at the same address from pods and from the node.
3. `deploy/k3s/deploy.sh` creates the namespace, generates the passwords into a Secret and `credentials.env`, and applies the manifests. MongoDB and Kafka are StatefulSets with local-path volumes, and the dashboard is a Deployment with the reader user.
4. `deploy/k3s/spark-submit.sh <script> ...` runs any Spark script as a Kubernetes application. It authenticates with a two-hour token of the namespace's `spark` service account (least privilege). Driver and executor pods use `hostNetwork` and read the checkout by `hostPath`.

The whole pipeline ran this way on 23–24 November 2026 on two separate single-node setups (the macOS VM and the Windows laptop). Batch gave `visits.jsonl` SHA-256 `e9cd0334…`, identical to the local run. The stream from Kafka had 0 unexplained differences against batch. The second import of the updates applied nothing new. On the VM, a killed DataNode lost no block: reads continued and replication returned to 2 when the node came back. For development without Kubernetes, `scripts/demo_end_to_end.sh all` runs the same day through local HDFS, Kafka, MongoDB and the dashboard.

**Several machines.** `deploy/k3s/multinode-server.sh` and `multinode-worker.sh` turn the node into a cluster over Tailscale. HDFS listens on the node address, the worker runs a k3s agent and a DataNode, and `HARBORTRACE_SPARK_NODES=all` lets executors run on the worker while the driver stays on the main machine. A teammate's MacBook (Ubuntu VM, arm64) joined on 10 December 2026, and a second one on 11 December. On 12 December, with three machines, `multinode-check.sh` passed: executors ran on all three, every block was replicated to each worker, and the result had the single-node SHA-256 `e9cd0334…`. `multinode-failover.sh` passed in three cases. When a worker's executor was killed, the job was done at 36 s. When the worker VM was switched off during a three-day job, it was done at 547 s with the same hash `9f05c24f…` and 0 missing blocks. When the worker was cut off the network on a phone hotspot, it was done at 238 s. The dashboard page `/cluster` shows executors, tasks and DataNodes per machine as this happens, and `deploy/k3s/demo.sh` runs each case with one command ([multi-node guide](../deploy_multinode.md#three-machines-12-december-2026)).

This strategy has clear limits. The main machine runs the k3s server, the NameNode, MongoDB and Kafka, so there is no high availability. MongoDB and Kafka run one replica each, without TLS. Streaming executors stay on the main machine, because they write update files locally. Host networking is kept from the single-node design.

## 3.4 Monitoring setup

| Layer | Tool | What it watches | Alert or output |
|---|---|---|---|
| Streaming engine | `scripts/engine_monitor.py <output> [--follow] [--kafka-bootstrap] [--logs]` | Per-microbatch time, watermark, offsets, accepted, late, invalid, buffered, updates; Kafka lag; WARN and ERROR lines in the run's logs | Thresholds (batch > 120 s, late > 1%, invalid > 0.1%, buffer > 500,000, watermark stuck for 5 batches, lag > 1,000,000; a batch not committed after 300 s is critical, exit status 2). Events appended to a JSON-lines file |
| Batch engine | Artifact manifest and `spark-plan.txt` | Row counts, status counts, partitions, master, elapsed time, physical plan | The run fails before publishing if a check fails |
| Serving | `serving.health`, dashboard `/healthz` and `/metrics` | No active generation, incomplete or mismatched generation (HTTP 503), stale generation (> 36 h), stuck loading (> 30 min), provisional lag (> 15 min) | Health status and an `audit_log` collection for every publication step |
| Storage and queue | `hdfs-smoke.sh`, `hdfs fsck -files -blocks -locations`, Kafka diagnostic consumer | Live DataNodes, replicas per block, under-replicated blocks; sent against received messages by offset | PASS or FAIL with counts |
| Kubernetes | `kubectl get pods`, `kubectl logs`, readiness probes | Pod state and restarts | Kubernetes restarts failed pods |
| Spark | Spark UI (`--spark-ui`, port 4040) | Stages, tasks, shuffle, executor memory, live only | – |
| Cluster | dashboard page `/cluster` | Nodes, executors, tasks and DataNodes per machine, once a second | Live view during the demo |

## 3.5 Advanced analytics

The analytics runner (`scripts/analytics_run.py`) reads the 14-day all-port batch: 276,691 visits from 98,683,129 observations of 17,482 vessels. It ran in 108.6 s with `local[2]` and a 1 GB driver heap ([analytics run](../evidence/analytics-2024-01-02_15.json)). Only KMeans requires at least 20 complete reconciled visits per port.

**MLlib KMeans on port profiles.** 133 ports passed the gate. Each port has seven standardized features, such as median stay, the share of censored visits and visits per vessel. We tried k from 2 to 4 with three seeds each and chose by mean silhouette. k = 4 scored 0.506, against 0.477 for k = 2 and k = 3, and seed agreement was 0.86–0.92, so the margin is small.

| Cluster (k = 4) | Ports | Median stay | Censored share |
|---|---:|---:|---:|
| Short stays | 55 | 48 min | 0.33 |
| Medium stays | 20 | 85 min | 0.58 |
| Gappy, often censored | 35 | 115 min | 0.87 |
| Long stays | 23 | 415 min | 0.74 |

**GraphFrames on port transitions.** Edges link consecutive visits of a vessel, including candidates. We found 247 ports, 1,570 directed port pairs and 259,209 consecutive visit pairs. 76% of the pairs return to the same port. There are 26 strongly connected components, the largest with 220 ports, and unweighted PageRank ranks port 2417 highest. The edge and component counts were checked independently in Python. The graph counts adjacency in time, not routes.

**Joins.** Visits were joined with the port and vessel tables (247 ports, 17,482 vessels), with adaptive execution and automatic broadcast turned off so that each plan is the one requested. All three plans gave the same 276,691 rows and the same hash over every column, over 6 timed rounds.

| Plan | Joins in the physical plan | Median |
|---|---|---:|
| Sort-merge both | 2 sort-merge | 0.73 s |
| Broadcast ports | 1 broadcast hash + 1 sort-merge | 0.32 s |
| Broadcast both | 2 broadcast hash | 0.21 s |

**Other techniques.** The same runner uses window functions (`lag`, `lead`, `row_number`, a rolling average, `dense_rank`), pivot and `unpivot` checked to preserve totals, a Python UDF that buckets visit durations, and JVM custom aggregates for the censored share and the median absolute deviation. Statistics include quantiles, skewness and correlation. We flag days with |z| ≥ 2 against the preceding seven days. Between a port’s first and last arrivals, days without arrivals count as zero. A coverage gap can therefore look like a drop in traffic.
