# Lesson 1: Every source row accounted for

Topic: Data Ingestion.

Evidence: [data and infrastructure guide](../data_infrastructure.md), [week-five ingestion](../history/week05_ingestion.md), [k3s deployment](../deploy_k3s.md).

## Problem Description

HarborTrace ingests NOAA AIS (Automatic Identification System) position files and the USACE port-boundary layer. One day is a 227 MB GeoParquet file with 7,293,408 positions for the whole United States; the port layer has 370 polygons, some of them geometrically invalid. Before any visit can be reconstructed, every position must be

- validated (nine-digit MMSI, UTC time, finite coordinates, non-negative speed) and either kept or quarantined with a reason;
- given stable identities (`source_record_id` from file and row, `logical_id` from vessel, time and point) so reruns, replays and retries can be recognised;
- assigned to a port polygon with explicit uncertainty (overlap, repaired boundary, near boundary);
- deduplicated: identical positions kept once, conflicting positions for one vessel and time rejected;
- accounted for: canonical + invalid + duplicate + conflict + outside region = source rows.

Two delivery paths are needed: files for batch (fourteen days are about 106 million rows) and a replay stream into Kafka for the streaming engine. Both had to fit one laptop and later a Kubernetes node.

## Approaches Tried

| Approach | Result |
|---|---|
| Single-process preparation: PyArrow batches, Shapely point-in-polygon per row, SQLite disk index for duplicate groups (week five) | Correct and the row-for-row reference, but 268 s for one day with two ports; with all 368 usable ports the per-point test costs 33.9 s per 21,141 points, hours per day |
| `STRtree.query(points, predicate="covered_by")` | Slower than the scalar loop for the two large Los Angeles/Long Beach polygons: the predicate prepares the points, not the polygons |
| Spark job caching intermediate results with `persist()` | Worked for one day; on fifteen days (106,206,861 rows) it failed after 6.7 hours with `OutOfMemoryError` in Spark's memory store (8 GB heap) |
| Duplicate rule "keep the row with the smallest `source_row`" | Kept the same observation twice when it sat at the same row of two files (row numbers restart in every file); found by a unit test with the source written twice |
| Kafka publisher reading only `*.jsonl` and requiring sorted event time per vessel | Could not publish the engine's `bucket=*/part-*.txt` replay output, and flagged its unsorted buckets as failures |

## Final Solution

**Batch: `spark_prepare.prepare_spark`.** Spark reads the source with its file name and row index (`_metadata.file_name`, `_metadata.row_index`, equal to the PyArrow ordinal), so identities match the reference exactly. Rows are validated by the same `quality.canonicalize` inside `mapInArrow` batches. Ports come from `spatial.PortIndex`, which takes STRtree candidates and then applies `covers` with prepared polygons and a vectorized boundary distance. It equals the per-point rule on every sampled point and is 170 times faster for all ports (0.20 s against 33.9 s). Duplicate and conflict groups (`mmsi`, `event_time`) are resolved with window functions, keeping the minimum `(source_file, source_row)`. Intermediate results are staged as Parquet next to the output instead of cached. The output consists of `day=YYYY-MM-DD` Parquet partitions, a quarantine with reasons and a manifest with source hashes and row accounting. It is published by rename and never overwritten.

| Run | Source rows | Canonical rows | Time | Check |
|---|---:|---:|---:|---|
| 1 Jan 2024, two ports | 7,293,408 | 235,713 | 26.5 s | equal to the single-process reference row for row, including quarantine (268 s) |
| 1 Jan 2024, 368 ports | 7,293,408 | 7,270,776 | 122 s | 20,000 sampled assignments equal to the per-point rule |
| 1–15 Jan 2024, 368 ports | 106,206,861 | 105,953,905 | 1,246 s | 3,036 duplicates + 530 conflicts + 249,390 outside the region; accounting closes |
| 1 Jan 2024 as Spark pods on k3s, to HDFS | 7,293,408 | 235,713 | 46.5 s | pinned counts; batch engine on the result gives the same `visits.jsonl` SHA-256 as locally |

**What dirty data is left after preparation.** Validation only rejects what is certainly wrong. Positions that are valid one by one can still be wrong as a sequence, so on 11 December we measured what reaches the engine on 1 January, all ports (`scripts/audit_dirty_data.py`, [evidence](../evidence/dirty-data-2024-01-01/)):

| Residual problem | Measured | What happened to it |
|---|---|---|
| Position jumps: consecutive positions of one vessel implying more than 50 knots | 1,622 of 7,278,250 pairs (0.022%), 129 vessels | Not rejected: one jump does not say which of the two positions is wrong |
| Isolated spikes (the moves into and out of the point are both faster than 50 knots) inside a port polygon | 344; in 53 both neighbours are in the same port, in 291 at least one neighbour is not | 66 are one-observation `candidate` visits, excluded from analysis by the 10-minute confirmation rule. 278 fall inside visits with other observations (242 reconciled, 36 candidates). The 344 spikes lie in 140 distinct visits, 55 of them reconciled. Removing one spike at a time and rebuilding the vessel's visits ([`spike_ablation.py`](../evidence/dirty-data-2024-01-01/spike-ablation.json), 344 trials) leaves 22 of the 55 reconciled visits unchanged in every trial; the other 33 change in at least one trial (a bound moves or the visit splits), and **9 of them (0.04% of the day's 20,487 visits) lose all confirmation** in at least one trial (19 trials). A spike inside a stay can therefore confirm or join a visit. This measures how sensitive the rules are to a flagged point; without ground truth we cannot say every spike is wrong. Not filtered |
| Vessels with 3 or more jumps above 500 knots in one day | 29 MMSIs (one jumped 463 times, median 969 km) | Suspected shared or spoofed MMSI: the pattern fits two transmitters on one identity, but we have no independent evidence. Not split: their 204 visits (1.0%, 109 reconciled) stay in the results and are the largest known error |
| Stations that are not ships (MMSI prefix 99 aid to navigation, 97x distress beacon, 98x, 8x, invalid country code) | 20 of 20,487 visits (0.1%) | Kept; NOAA already removes most of them before publication |
| Short entries at a boundary | 3,735 `candidate` visits; 2,267 visits flagged `short_excursion_or_boundary_jitter` (2,140 reconciled, 127 candidates) | Candidates are kept but not confirmed, and the dashboard and analytics count only `reconciled` visits by default. The flag marks a short excursion; most flagged visits are confirmed by a longer stay |

On the two core ports, none of these problems occurs apart from short entries: 63 jumps, one spike outside any port, and every visit comes from a ship MMSI.

**Cleaning decisions and the alternatives we rejected.** Every rule changes a count in the result, so each one was chosen against the alternatives below. The principle is to correct nothing by guessing. What is valid but unusual is kept with a flag, and only what is certainly wrong is rejected, with a reason.

| Problem in AIS data | Alternatives considered | Decision | Why |
|---|---|---|---|
| MMSI not 9 digits, missing time, position outside ±180/±90 (including the "not available" values 181/91), negative speed | Pad or guess the identity; take the time of the previous row; interpolate the position; clip the speed | Quarantine with a reason code | A guessed identity or time attaches a position to the wrong vessel or moves a visit boundary; an interpolated point was never reported |
| Speed above 60 knots with a normal position | Reject the row; cap the speed | Keep and flag `suspicious_sog`; the flag is carried into the visit | Visits are built from positions, not speed; rejecting would lose a valid position |
| Same vessel, same instant, identical position (resent message) | Keep both; keep the latest | Keep one, count the others as `duplicate` | Same information; keeping both doubles the observation count |
| Same vessel, same instant, different positions | Keep the first; average; keep the one inside the port | Reject the whole group (`same_time_position_conflict`) | Nothing says which is right; any choice would decide a visit by file order |
| One impossible jump into a port | Delete points above a speed limit; smooth the track | Keep; on its own it becomes at most a one-observation `candidate` | A speed filter also deletes real points after a long gap, and the visit rule stops a lone spike from making a confirmed visit. Inside a stay a spike can still confirm or join a visit: on 1 January removing a single spike takes the confirmation away from 9 of 55 reconciled visits that contain one. A filter that drops a point only when both moves are impossible is the next step |
| Passing through a port in less than 10 minutes | Count it; drop it | `candidate` with `insufficient_confirmation`, excluded from analytics by default | A crossing is not a stay, but a reviewer can still see it |
| No message for more than 30 minutes inside a port | Join both parts | Split; the first part is flagged `long_gap_unknown_continuity`, the second is left-censored | The vessel may have left and come back |
| Positions within 100 m inside the port boundary | Move the boundary; ignore | Keep and flag `near_boundary` | The polygon is a statistical area, not a quay line; GPS error flips inside and outside |
| Messages out of order | Process in arrival order | Batch sorts per vessel by event time; streaming waits up to the watermark | Arrival order belongs to the network, not to the vessel |
| One MMSI used by two transmitters | Split by plausible speed; drop the MMSI | Not solved: measured (1.0% of visits) and reported as a limitation | Splitting needs a track-association step we did not build and verify |

**Fifteen named scenarios.** `src/harbortrace/scenarios.py` holds one small case per row of the table above (and a clean reference): a few raw rows around a fictional port, the problem, the alternatives, the decision and the expected outcome. Each case runs through the production functions (`quality.canonicalize`, the region check, `spatial.assign`, `quality.classify_same_time`, `visits.VesselTracker`) and is a unit test (`tests/unit/test_scenarios.py`, 15 of 15 pass). `python scripts/dirty_scenarios.py` prints them in the terminal, and the dashboard's **Data quality lab** (`/quality`) shows each case with a map, the fate of every row, the row accounting and the resulting visits. A slider changes the 10-minute confirmation rule and reruns the case.

**Streaming: replay into Kafka.** `replay_id = SHA256(run, source record, copy index)` marks transport retries without inventing vessel activity. The publisher streams any replay files line by line (including Spark bucket directories, in time order), keys by MMSI and uses an idempotent `acks=all` producer. On a real day, 236,213 messages (500 seeded retry copies) were published at about 69,000 messages/s, and every one was delivered and read back.

**Provenance.** Source snapshots are pinned by SHA-256. A fresh download of the USACE layer on 15 November had different bytes (`81d652e9…` instead of `3419b3ba…`). The pipeline refused it. The new file was documented only after it reproduced every pinned count, and the pinned hash was left unchanged.

**Versioning.** Every input and output carries a version that a rerun can be checked against:

- **Sources:** pinned by SHA-256.
- **Datasets:** each manifest records its source hashes, the code revision and the row accounting.
- **Rules:** every visit records the `rule_version` it was built with.
- **Outputs:** a dataset is never overwritten; a rerun must name a new directory, and an existing one is refused.

A changed source, rule or code version is therefore a new dataset that can be compared with the old one, not a silent replacement.

## Key Takeaways

- Keep a slow, simple reference implementation and compare the fast one row for row. The vectorized assignment, the Spark preparation and the duplicate rule were all accepted on equality, and the duplicate bug was found by such a comparison.
- Identity design decides what deduplication can do: a row number is unique only within its file.
- Caching is not free at scale. Staging to files trades a little disk I/O for bounded memory, and it turned a run that failed after 6.7 h into one of 21 min.
- Account for every input row. A closing equation (here 106,206,861 = 105,953,905 + 3,036 + 530 + 249,390) catches silent loss immediately.
- Pin and verify sources by hash. A provider can change the bytes without changing the content, and accepting such a file must be a reviewed decision, not a silent one.
- Measure what passes validation, not only what it rejects. Row checks cannot see a vessel that seems to be in two places at once; a sequence check found 29 MMSIs with this pattern (suspected, not proven, shared identities). The next step would be to split an MMSI into tracks by plausible speed before reconstruction.
- Limits: the all-port output is checked by accounting and sampling, not row for row (the reference is too slow); replay generation still holds one day in memory.
