# HarborTrace

HarborTrace reconstructs **observed vessel presence in U.S. port areas** from AIS (Automatic Identification System) positions published by NOAA (National Oceanic and Atmospheric Administration) and port boundaries from USACE (U.S. Army Corps of Engineers). It uses a Lambda architecture: a batch path reconstructs complete visits from stored data, and a streaming path publishes provisional visits while data arrives, later corrected by batch. The system is built on Apache Spark (a distributed processing engine), HDFS (Hadoop Distributed File System), Kafka (an event-streaming platform), MongoDB (a document database) and a dashboard (a visual data interface).

```text
                  Data and infrastructure                Processing engine              Serving and analytics
NOAA AIS  ──►  canonical observations ──► HDFS  ──►  Spark batch     ──► completed batch ──►  MongoDB generations,
USACE ports    replay messages        ──► Kafka ──►  Spark streaming ──► provisional      ──►  dashboard, analytics
```

The [system architecture](docs/history/week03_architecture.md) and the [data contracts](docs/history/week03_contracts.md) define the components and the formats between them. Los Angeles (4120) and Long Beach (4110) are the core ports, checked row for row; every usable USACE port (368 of 370) is used for scale and analytics.

The final [report](docs/report/README.md) contains the problem definition, architecture, implementation and thirteen lessons learned.

## Components

HarborTrace has three components. They meet only at the versioned data contracts, so each one is developed and tested against small labelled fixtures (sample inputs with expected behavior) and connected to the real upstream output at integration. Synthetic examples verify behavior; real-data conclusions require real-data evaluation.

| Component | Responsibilities |
|---|---|
| **Data and infrastructure** | Source acquisition and quality, spatial assignment, HDFS, Kafka replay, deployment, infrastructure monitoring and recovery |
| **Processing engine** | Spark batch and streaming, visit reconstruction, late-data reconciliation, correctness checks and processing performance |
| **Serving and analytics** | MongoDB result storage and publication, dashboard, Spark analytics, model evaluation and application monitoring |

Group 15; members and the task split are in [docs/work.md](docs/work.md).

## Setup

Ubuntu / WSL2 (Windows Subsystem for Linux, version 2), Python 3.12 and Java 17. From a fresh checkout:

```bash
git clone https://github.com/nxk176/big_data_group_15.git
cd big_data_group_15
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64   # path of your Java 17
python -m pytest -q
```

The commands below use committed fixtures and need no running service unless stated.

## Data and infrastructure

Validates position records, assigns ports from the USACE boundaries, quarantines rejected rows, and publishes canonical observations (normalized position records) and replay messages. Canonical data is stored in HDFS with verified readback; replay messages are the Kafka input of the streaming engine.

```bash
PYTHONPATH=src python scripts/ingestion_check.py                # synthetic source -> canonical Parquet, rejected-row audit
PYTHONPATH=src python scripts/data_storage.py fixtures --check   # boundary fixtures still match a fresh preparation
PYTHONPATH=src python scripts/data_storage.py hdfs-readback      # needs a running HDFS (deploy/native/hdfs-*.sh)
PYTHONPATH=src python scripts/data_storage.py kafka-publish      # needs a running Kafka (deploy/native/kafka-*.sh)
PYTHONPATH=src python scripts/data_storage.py spark-prepare      # Spark preparation, compared row for row with the above
```

Fifteen named dirty-data scenarios (malformed identity, missing time, the 181/91 "not available" position, duplicates, same-instant conflicts, a position spike, a signal gap, boundary jitter, out-of-order arrival and more) run through the same production functions and are unit tests; each records the alternatives considered and why the rule was chosen (`PYTHONPATH=src python scripts/dirty_scenarios.py`, and the dashboard's *Data quality lab* at `/quality`).

The synthetic source accounts for 14 rows: 7 canonical, 3 invalid, 1 duplicate, 2 conflicting and 1 outside the region. On the real 1 January replay, all 236,213 messages published to Kafka were read back with identical accounting, also after a broker restart, and the streaming engine produced the same 370 visit identifiers from that topic as batch. Spark preparation equals the single-process preparation row for row on the real day and stores day-partitioned canonical data on HDFS with two replicas: fifteen days for every usable port (105,953,905 observations, 15.6 GB) in 21 minutes on one laptop. The whole pipeline also runs on single-node Kubernetes (k3s): MongoDB, Kafka, the dashboard and every Spark job as pods, HDFS with two DataNodes on the node. Guides: [HarborTrace on k3s](docs/deploy_k3s.md), [HDFS and Kafka on a new machine](docs/services_quickstart.md), [data and infrastructure](docs/data_infrastructure.md) (fixtures, portable HDFS and Kafka scripts, readback and replay results, limits) and [ingestion and spatial preparation](docs/history/week05_ingestion.md) (processing path, real pilot of 7,293,408 source rows, acquisition command).

**Several machines.** On 12 December 2026 three machines formed one k3s cluster over Tailscale, with an HDFS DataNode on each and replication 3. The batch engine gave the single-machine result with executors on one, two and three machines, and finished with the same result when a worker was lost mid-job. `deploy/k3s/demo.sh` runs each case with one command, and the dashboard page `/cluster` shows executors, tasks and DataNodes per machine while it happens ([multi-node guide](docs/deploy_multinode.md)).

## Processing engine

Turns canonical observations into the completed-batch artifact that serving imports, and replay messages into provisional updates with Spark Structured Streaming. Streaming state per vessel is bounded: observations wait in a buffer until the event-time watermark passes them, then feed constant-size visit state machines and are discarded.

```bash
PYTHONPATH=src python scripts/engine_batch.py --fixture
PYTHONPATH=src python scripts/engine_stream.py --fixture
```

On one laptop, batch reconstructed 5,081 visits from 3,264,274 real observations (2–15 January 2024), and streaming replayed 236,213 real messages for 1 January from files and from Kafka, producing the same 370 visit identifiers as batch. The [processing engine guide](docs/processing_engine.md) gives the design, commands, measurements, late-arrival and restart experiments, and limits. The same jobs run as Spark pods on k3s against HDFS, Kafka and MongoDB. Further machines join the cluster over Tailscale: on 10 December batch executors ran on two machines, read HDFS blocks replicated to both, and gave the same SHA-256 as one node; a third machine joined on 11 December ([multi-node guide](docs/deploy_multinode.md)).

The first batch slice (repartition by MMSI, the Maritime Mobile Service Identity; sort within partitions; apply the visit state machine) is still runnable with `PYTHONPATH=src python scripts/visit_fixture_check.py`. It checks five synthetic scenarios and one real excerpt visit; the [demo guide](docs/history/week04_demo_guide.md) explains each result.

## Serving and analytics

Validates completed batch outputs and publishes them as immutable MongoDB generations with a single active pointer, applies provisional streaming updates, serves a read-only dashboard and runs Spark analytics (window functions, pivot/unpivot, UDF and custom aggregates, join plans, time series, MLlib behind a usable-sample gate, and a port-transition graph).

Start the historical demo from the repository root.

```bash
PYTHONPATH=src:. python scripts/serve_dashboard.py --memory
```

The dashboard opens on the recorded Spark run for January 1, 2024. Inspect the two processing paths, then change the allowed lateness in the separate two-port experiment. [Local dashboard](http://127.0.0.1:8050/#pipeline)

Open *Harbor map* to replay two Los Angeles reports. In *Test the visit rule*, change the minimum from 10 to 20 minutes to see the same reports produce a candidate visit.

*Port atlas* shows the active publication or archived counts for 204 ports. *Visit records* queries the current database. To run a Spark port ranking, start the server with Java 17 and a completed artifact. This example uses the included synthetic batch.

```bash
PYTHONPATH=src:. SPARK_LOCAL_IP=127.0.0.1 python scripts/serve_dashboard.py \
  --memory --load-fixtures --spark-artifact tests/fixtures/serving/generation_a
```

To try the tables with synthetic data, start the server with `--memory --load-fixtures`. Run the publication and analytics examples from the repository root.

```bash
PYTHONPATH=src python scripts/serving_import.py --memory demo
PYTHONPATH=src python scripts/analytics_run.py --synthetic
```

The [serving and analytics guide](docs/serving_analytics_guide.md) covers the boundary formats, MongoDB commands and observed results. On real data, the 1 January all-port batch (20,487 visits across 204 ports) gave equal counts in MongoDB, the manifest and the dashboard API. The 14-day analytics run clustered 133 ports and built the port-transition graph ([results](docs/evidence/analytics-2024-01-02_15.json)). On k3s, MongoDB runs with separate reader and writer accounts, and a backup was restored and verified ([deployment](docs/deploy_k3s.md)). Not done: TLS, a replicated MongoDB and the 26-case human review of visits.

The [week-6 serving evidence](docs/history/week06_serving.md) records 12 passing integration tests against a real local MongoDB server with synthetic inputs.

The [weeks 7–15 evidence](docs/serving_evidence.md) records directory imports, concurrency fixes, consistent dashboard filters, and analytics execution.
It includes local MongoDB/HTTP measurements and a small real AIS integration example.

## Data and design references

- [Proposal](docs/history/week01_proposal.md) and [Hadoop/HDFS note](docs/history/week02_hadoop.md).
- [Lambda architecture](docs/history/week03_architecture.md), [data contracts](docs/history/week03_contracts.md) and [visit decision table](docs/visit_decision_table.md): component roles and reconstruction rules.
- [Checkpoint and data provenance](docs/history/week04_checkpoint.md): source providers, checksums, row accounting and local pilot measurements.
- [Synthetic scenarios](tests/fixtures/reference_cases.json) and [real NOAA excerpt](tests/fixtures/real_ais_excerpt.jsonl).

The full 1 January NOAA pilot is stored locally: 7,293,408 source rows and 235,713 regional canonical observations. Large files are excluded from Git; their provenance and checksums are documented. Port boundaries come from the USACE **Ports layer, ID 0**, within the Port and Port Statistical Area service. Observed area presence does not establish berth occupancy or a verified commercial port call.

## Provenance

A fuller prototype was built locally before the repository's first commit; commits record reviewed changes, not the dates code was first written. Development used AI coding assistants (Codex and Claude); every change was reviewed and tested before it was merged. Bulk datasets, environments, credentials and generated reports are excluded from Git.
