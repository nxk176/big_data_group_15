# Lesson 1: Every source row accounted for

Topic: Data Ingestion. Evidence: [data and infrastructure guide](../data_infrastructure.md), [week-five ingestion](../history/week05_ingestion.md), [dirty-data audit](../evidence/dirty-data-2024-01-01/).

## Problem Description

- **Context.** The input comes from two public sources: NOAA AIS position files (one 227 MB GeoParquet file per day, 7,293,408 positions for the whole United States) and the USACE port layer (370 polygons, some geometrically invalid). The same data must reach the batch engine as files and the streaming engine as a Kafka replay.
- **Challenges.** Every position must be validated, given a stable identity, assigned to a port with explicit uncertainty, and deduplicated. Resent messages, conflicting positions and late messages must be told apart. Fifteen days are about 106 million rows, on one laptop.
- **System impact.** A silently lost or duplicated row changes a visit. A guessed identity or time attaches a position to the wrong vessel.

## Approaches Tried

| Approach | Result |
|---|---|
| Single-process preparation with Shapely, one point-in-polygon test per row | Correct and kept as the row-for-row reference, but 268 s for one day and two ports, and hours per day for all ports |
| Spark job caching intermediate results with `persist()` | Failed after 6.7 hours on fifteen days with `OutOfMemoryError` |
| Duplicate rule "keep the smallest `source_row`" | Kept the same observation twice when it sat at the same row of two files; found by a unit test |

## Final Solution

`spark_prepare.prepare_spark` reads each file with its row index, so identities match the reference exactly. Rows are validated by the same `quality.canonicalize` inside `mapInArrow` batches. Ports come from `spatial.PortIndex` (STRtree candidates and prepared polygons), which equals the per-point rule on every sampled point and is 170 times faster. Duplicate and conflict groups are resolved with window functions over (`mmsi`, `event_time`). Intermediate results are staged as Parquet instead of cached. Each dataset is published by rename with a manifest of source hashes and row accounting, and it is never overwritten.

| Run | Source rows | Canonical rows | Time | Check |
|---|---:|---:|---:|---|
| 1 Jan 2024, two ports | 7,293,408 | 235,713 | 26.5 s | equal to the reference row for row (268 s) |
| 1 Jan 2024, 368 ports | 7,293,408 | 7,270,776 | 122 s | 20,000 sampled assignments equal to the per-point rule |
| 1–15 Jan 2024, 368 ports | 106,206,861 | 105,953,905 | 1,246 s (local) | 3,036 duplicates + 530 conflicts + 249,390 outside the region |
| 1 Jan 2024 as Spark pods on k3s, to HDFS | 7,293,408 | 235,713 | 46.5 s | batch engine gives the same `visits.jsonl` SHA-256 as locally |

**Cleaning decisions.** The principle is to correct nothing by guessing. What is certainly wrong is quarantined with a reason, and what is valid but unusual is kept with a flag. An observed span under 10 minutes counts as a candidate visit. Only reconciled visits meet the confirmation rule.

| Problem in AIS data | Decision |
|---|---|
| Invalid MMSI, missing time, impossible position, negative speed | Quarantine with a reason code |
| Same vessel and instant, identical position (resent message) | Keep one and count the rest as `duplicate` |
| Same vessel and instant, different positions | Reject the group, because nothing says which is right |
| Speed above 60 knots with a normal position | Keep and flag `suspicious_sog` |
| Lone impossible jump into a port | Keep; on its own it becomes at most a one-observation `candidate` |
| Gap of more than 30 minutes inside a port | Split the visit and flag the uncertain continuity |
| Messages out of order or late | Batch sorts by event time; streaming waits for the watermark (Lesson 3) |

Fifteen of these cases are runnable scenarios (`src/harbortrace/scenarios.py`). They run through the production functions and pass as unit tests (15 of 15). The dashboard's Data quality lab shows each case with a slider for the 10-minute rule.

**Dirty data that passes validation.** On 1 January, 1,622 of 7.3 million consecutive position pairs implied speeds above 50 knots. We removed each of 344 in-port spikes in turn and reconstructed the visits. Of 55 affected reconciled visits, 9 lost confirmation in at least one trial. We also found 29 MMSIs with at least three jumps above 500 knots. We kept their 204 visits (1.0% of the day). Shared or spoofed identities are possible, but we have no independent confirmation.

**Streaming input and versioning.** The replay publisher keys messages by MMSI and uses an idempotent `acks=all` producer. A real day of 236,213 messages (500 seeded retry copies) was sent at about 69,000 messages/s and read back in full. Sources are pinned by SHA-256, and every visit records its `rule_version`, so a changed source or rule produces a new dataset. A USACE download on 15 November had different bytes (`81d652e9…` instead of `3419b3ba…`) and was refused until it reproduced every pinned count.

## Key Takeaways

- **Data quality.** Account for every input row. The closing equation 106,206,861 = 105,953,905 + 3,036 + 530 + 249,390 catches silent loss at once.
- **Duplicates.** Identity design decides what deduplication can do, because a row number is unique only within its file.
- **Multiple sources and versioning.** Pin sources by hash. A provider can change bytes without changing content, and accepting such a file must be a reviewed decision.
- **Late data.** Ingestion keeps event time and never reorders by arrival. The engines decide what counts as late.
- **Recommendation.** Keep a slow, simple reference, and accept a fast implementation only when it is equal row for row.
- **Limits.** The all-port output is checked by accounting and sampling, not row for row. The 29 suspected MMSIs are measured but not split into separate tracks.
