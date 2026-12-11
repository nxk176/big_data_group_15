# Lesson 9: Provisional visits that never went away

Topic: Data Quality & Testing.

Author: Nguyen Quang Huy (serving and analytics). Drafted by Nguyen Xuan Khai from the serving evidence. Evidence: [serving evidence](../serving_evidence.md), [serving and analytics guide](../serving_analytics_guide.md), [k3s deployment](../deploy_k3s.md).

## Problem Description

The serving layer receives two kinds of engine output:

- **completed batch artifacts:** `visits.jsonl` plus a manifest;
- **directories of streaming updates:** `updates/batch=<n>/` with a `_SUCCESS` marker.

It publishes them to MongoDB for the dashboard and for analytics. A wrong record that reaches MongoDB is shown to users and counted in every summary.

Correct totals alone prove little. A visit can have the right count but a wrong identity, an exit before its entry, a span that does not match its timestamps, or a censoring flag that contradicts a null bound.

Our tests had to answer three questions:

- Is every published record internally consistent and traceable to its source?
- Do retries, races and crashes leave the database correct?
- Do the numbers on the dashboard equal the numbers the engine produced?

## Approaches Tried

| Approach | Result and trade-off |
|---|---|
| Unit tests against `mongomock` only | Fast and isolated, but `mongomock` cannot show index use, write concerns or real concurrent writers |
| Synthetic fixtures with known outcomes (12 visits; a 1,979-visit generator over 12 ports) | Exact expected results for every rule. They show that the code works, not that real visits are right |
| A committed real AIS excerpt (2 observations, 1 visit) through the engine, MongoDB and HTTP | First real end-to-end check: manifest, stored, summary and HTTP totals all equal 1. Too small to find data-dependent bugs |
| Full real day, all ports (20,487 batch visits, 323,353 stream updates) | Found a bug that every test had missed: after the batch generation was activated, all 20,375 provisional visits were still shown next to it |
| A test of a batch rewritten after import, which failed only now and then | Not test noise. When the marker file was replaced, the file system reused its inode, and coarse timestamps hid an in-place rewrite of the same size. The importer could take a changed batch for an unchanged one |

## Final Solution

**Validation at the boundary.** `serving.load_artifact` and the update validator run before any database write. They check:

- the contract version, required fields and types, and UTC offsets;
- interval order, span arithmetic, and agreement between censoring flags and null bounds;
- the bounded source sample, sorted flags, and the recomputed `visit_id`;
- for an artifact, the SHA-256 of `visits.jsonl` against the manifest, the counts, status totals, rule version and duplicate IDs.

A record that fails is rejected with a reason, and the published view stays as it was.

**Fixes found by real data.**

- The reader now hides a provisional visit whose `visit_id` the active generation contains. On the same 1 January data, provisional visits shown after activation went from 20,375 to 0, while all 469,689 stored versions and 49 receipts stayed unchanged. On 3 December the one-day end-to-end run again showed 0 after activation.
- The importer now keeps the `_SUCCESS` marker open while it reads, so the inode cannot be reused. It compares the bytes of every part file before and after, and a batch that changed during the read stays pending.

**Test levels.**

| Level | What it covers | Count / result |
|---|---|---|
| Unit | Serving rules (33), directory importer (13), dashboard (25), analytics (23 across 4 modules) | in the full suite |
| Integration, real MongoDB | Publication races, provisional races, invalid input, a killed publisher and its recovery | 29 passed (20 Nov) |
| Integration, deployed k3s | Reader and writer roles, refused writes, the published generation | 2 passed (5 Dec) |
| End to end | One real day through engine, Kafka, MongoDB and dashboard, locally and on k3s | counts equal at every step (3 Dec) |
| Full suite | `PYTHONPATH=src:. python -m pytest -q` | 273 passed, 32 skipped, 0 failed (11 Dec) |

The last known failure, the test of a missing Java runtime, was a fault of the test: it pretended that every file existed. It was fixed on 11 December. The 32 skips need a running service (MongoDB, HDFS, Kafka or k3s) and are run separately against those services.

**Performance tests.**

- Import of one real day of updates: 323,353 updates in 350.9 s. The retry reused all 49 batch receipts in 13.3 s and applied nothing twice.
- Median query times on a local server: visit query 1–2 ms, summary under 1.3 ms, HTTP visit endpoint under 2 ms.
- A regression test records 100,000 timings and checks that the memory used by metrics stays constant.

**Reconciliation on real data.** For the 1 January all-port batch, MongoDB, the manifest, `/api/visits` and the sum from `/api/summary` each counted 20,487 visits across 204 ports.

**Provisional visits whose identity changed.** A review of the reader found a case the tests had missed. The reader hid a provisional visit only when the active generation held the same `visit_id`. That identity includes the first inside observation, so a late message that moves the first observation earlier gives the batch visit another `visit_id`. The provisional visit then stayed visible next to its corrected batch version. The 3 December run showed no such case (0 of 2,276 provisional records visible), but that run had no late messages. The first three fixes all tried to describe which part of the data a batch had read: everything before its newest observation, then a port list and a period, then the port-days its visits spanned. Each review found inputs they got wrong: other ports, skipped days, `--ports all` over filtered input, a batch that read only part of a day. The rule that held makes no such claim. When a batch visit of the same vessel at the same port has an inside interval that intersects the provisional visit's (ends included), the batch result takes priority, so the dashboard does not count the visit twice. A provisional visit that no batch visit intersects stays visible. The rule does not prove that the two records are the same stay; it decides which one the dashboard shows. The fourth review found one more case: times are ISO-8601 strings, and the validator accepts several spellings of one instant (`20240101T00:05:00+00:00` and `2024-01-01T00:05:00+00:00`). Compared as strings, these did not intersect. The reader now parses times before comparing them and keeps the stored strings unchanged, because `visit_id` hashes the string as received, so data and replays an earlier version accepted stay valid. The fifth review found the same issue in the date filter and the order of provisional visits, which MongoDB applied to the strings: a basic-format 00:20 visit sorted after an extended-format 00:40 one and fell out of a one-day filter. Provisional visits are now filtered and ordered on parsed instants in the reader. Batch artifacts are filtered and sorted in MongoDB, so packaging and loading now share one check that requires the spelling the engine writes, and packaging also rejects duplicate visit IDs and a mismatched rule version before it writes anything; all 59,979 visits in the 27 local artifacts and all 740 batch and 4,548 provisional records on the deployed MongoDB already use it. Tests cover a 5-minute shift (hidden), touching ends (hidden) and one microsecond later (visible), basic-format times and their replay (hidden), an earlier day, a later time on the same day, another port and another vessel (all visible), date filter, order and page limit over mixed spellings, and a batch artifact in basic format (rejected by both the packager and the loader). The dashboard form takes UTC dates only. On the deployed MongoDB, 0 of 4,548 stored provisional records were visible under the active 370-visit generation, in under 0.1 s. The check runs in Python over the provisional rows that match the query, which is fine at this size; at millions of rows it would belong in a MongoDB `$lookup`.

## Key Takeaways

- **Validate invariants, not just totals.** Recomputing `visit_id`, span and censoring per record catches what a count cannot.
- **Run on real data at full size.** The replacement bug passed every synthetic test and appeared only with 20,375 real provisional visits.
- **Never dismiss an intermittent failure as noise.** The flaky rewrite test exposed a real race in change detection.
- **Test the failure paths deliberately.** That means retries, races, a killed publisher and a rewritten batch, each with an expected database state afterwards.
- **Label the evidence.** Synthetic, small real excerpt and full real run answer different questions. The 26-case human review of visits planned earlier was not done, so the accuracy of visits against human judgement is not measured.
