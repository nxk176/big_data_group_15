# 1. Problem Definition

## 1.1 Selected problem

The question is **which vessels were in which port area, and from when to when**. **Who needs the answer.** Port operators, shipping analysts and researchers use such visit records to see how long ships stay, how busy each port is by hour, and how vessels move between ports. Commercial port-call data is paid and closed. HarborTrace builds the same kind of record from open data and states how certain each record is. Its source is AIS (Automatic Identification System), through which ships broadcast their position, speed and identity (MMSI, the Maritime Mobile Service Identity) every few seconds to minutes. NOAA publishes the US coastal AIS positions as one file per day.

**Objective.** **Measure port activity from free ship data**: how long ships stay, how busy each port is, and which ports are linked by vessel moves. To do this, HarborTrace produces **one record per port visit for all 368 US port areas**: the vessel (MMSI), the port, when it entered, when it left, and how certain each of these is (status and quality flags). The records must be repeatable, computed on a distributed cluster, and available in two versions: a final history from the batch path and a provisional view, minutes behind the data, from the streaming path. We judge the result by five criteria, each checked against a recorded run:

| Criterion | Result | Where |
|---|---|---|
| Correct and repeatable | same SHA-256 on every rerun and on 1, 2 and 3 machines; 0 unexplained stream–batch differences over 276,691 visits | Lessons 2, 3 |
| Full scale | January 2024: 221.3 million positions to 589,645 visits in 34 min on one laptop | Lesson 8 |
| No silent data loss | 106,206,861 rows in 15 days, each kept or set aside with a reason | Lesson 1 |
| Fault tolerant | job finished after a worker was lost, same SHA-256 | Lesson 11 |
| Usable | read-only dashboard filtered by port, date, status and vessel, e.g. confirmed arrivals per hour in one port | Lesson 4 |

HarborTrace reconstructs **observed port visits** from these positions and the USACE port-area polygons. A visit is a period during which a vessel's positions show it inside one port area. It carries **time bounds and uncertainty** (first and last observation inside the port, the possible entry after and exit before, and whether the data cut the visit at the start or end of the input, called censoring), **a status** (`reconciled` when presence is confirmed (at least 10 minutes of observations inside), `candidate` when there is too little observed time (flag `insufficient_confirmation`; analysis excludes these by default), and **quality flags and provenance** (the source records it was built from and the rule version).

The rules, from the [visit decision table](../visit_decision_table.md): presence is confirmed after 10 minutes of observations inside a port; exit is confirmed by an observation outside at least 10 minutes after the first one outside; a gap of more than 30 minutes between two observations breaks continuity.

Observed presence in a port polygon is not proof of berth occupancy, cargo handling or a commercial port call, which is why the reports and the dashboard use the term "observed visit".

## 1.2 Suitability for big data

| Property | In HarborTrace | Consequence |
|---|---|---|
| **Volume** | One day is a 227 MB GeoParquet file with 7,293,408 positions. Fifteen days are 106,206,861 source rows. The canonical data for 368 ports is 15.6 GB (31.3 GB with two HDFS replicas). The 14-day replay is 63.4 GB | Data that size has to be stored and processed in partitions: HDFS for storage, Spark for processing |
| **Velocity** | The 1 January archive averages 84 positions/s. A Kafka replay published about 69,000 messages/s. A separate 14-day file replay processed 98,683,129 messages in 672 microbatches | Kafka buffers bursts for stateful processing. Live arrival rates were not measured |
| **Variety** | Point positions (time, coordinates, speed, identity) and polygon geometry (370 port areas, two of them invalid as published) | A spatial join between points and polygons before any time logic |
| **Veracity** | Duplicate positions (3,036 in 15 days), conflicting positions for one vessel at one instant (530), invalid rows, coverage gaps (no observation at all on 12 January 2024 10:30–11:00 UTC), out-of-order and resent messages in the stream | Validation, quarantine with reasons, stable identities, watermarks, and a correcting batch layer |

A single process cannot keep up with data of this size:

- The per-point polygon test for every port costs 33.9 s for 21,141 points, which is hours per day. The vectorized spatial index takes 0.20 s.
- Single-process preparation of one day and two ports takes 268 s. The Spark job takes 26.5 s.
- Spark groups positions by vessel in one shuffle before reconstructing visits. The full batch took 730 s for 98.7 million observations on one laptop.

## 1.3 Scope

| Item | Scope |
|---|---|
| Source data | NOAA AIS 2024 GeoParquet, January 2024 (days 1–31). USACE Ports layer (ID 0), snapshot pinned by SHA-256 |
| Ports | **Core:** Los Angeles (4120) and Long Beach (4110), used for every row-for-row and field-for-field check. **Wide:** every usable USACE port, 368 of 370 (2 rejected because repair changes their area by more than 15%), used for scale and analytics |
| Periods | 1 January (pilot), 1–15 January (preparation benchmark), 2–15 January (streaming and analytics), 1–31 January (local batch) |
| Streaming input | A seeded historical **replay** of the canonical data through Kafka, with retry copies and optional delays. It is not a live AIS receiver |
| Processing | Spark batch for complete visits, Spark Structured Streaming for provisional visits, and reconciliation of the provisional view by batch |
| Serving | Immutable MongoDB generations with one active pointer, provisional updates, a read-only dashboard, and Spark analytics (statistics, time series, MLlib KMeans, GraphFrames) |
| Deployment | Kubernetes (k3s) for MongoDB, Kafka, the dashboard and every Spark job. Developed on one node; a second machine joined over Tailscale on 10 December and a third on 11 December: three k3s nodes and three HDFS DataNodes, one per machine |

## 1.4 Limitations

- **Mostly one physical machine.** The large measurements (up to the whole month) come from one laptop (WSL 2, 7.8 GB). The three-machine cluster ([multi-node guide](../deploy_multinode.md)) shows equal output and survival of a lost machine; on Wi-Fi and a phone hotspot it shows no stable speed-up, and the main machine is not highly available.
- **Replay, not live data.** Arrival delays are simulated, so the 10-minute watermark is not yet related to real AIS delays.
- **Observed presence only.** AIS coverage gaps, wrong or shared MMSIs and the vintage of the port polygons limit what a visit means. Gaps and censoring are reported, not filled. Suspected shared or spoofed MMSIs are detected but not split: on 1 January, 29 MMSIs jumped above 500 knots at least three times, and their visits are 1.0% of that day's visits (lesson 1).
- **Wide scope checked statistically.** At 368 ports the single-process reference is too slow for a row-for-row comparison. The preparation is checked by accounting and sampling. The engine is checked by restricting the wide data to the two core ports and comparing it with the published two-port result.
- **Time span.** The longest batch covers January 2024. One month cannot establish seasonal patterns.
