# Lesson 9: Provisional visits that never went away

Topic: Data Quality & Testing. Evidence: [serving evidence](../serving_evidence.md), [serving and analytics guide](../serving_analytics_guide.md).

## Problem Description

- **Context.** The serving layer receives completed batch artifacts (`visits.jsonl` with a manifest) and directories of streaming updates, and publishes them to MongoDB for the dashboard and analytics.
- **Challenges.** Correct totals prove little. A visit can have the right count but a wrong identity, an exit before its entry, or a censoring flag that contradicts a null bound. Retries, races and crashes must also leave the database correct.
- **System impact.** A wrong record that reaches MongoDB is shown to users and counted in every summary.

## Approaches Tried

| Approach | Result and trade-off |
|---|---|
| Unit tests against `mongomock` only | Fast, but they cannot show real concurrent writers or write concerns |
| Synthetic fixtures with known outcomes | Exact expectations for every rule; they show that the code works, not that real visits are right |
| A full real day, all ports (20,487 visits, 323,353 updates) | Found a bug every test had missed: after activation, all 20,375 provisional visits were still shown next to the batch result |
| A flaky test of a batch rewritten after import | Not noise: a replaced marker file could reuse its inode, so a changed batch looked unchanged |

## Final Solution

**Validation at the boundary.** Before any database write, the loader checks the contract version, required fields and types, UTC offsets, interval order, span arithmetic, censoring flags against null bounds, the recomputed `visit_id`, and for an artifact the SHA-256 of `visits.jsonl` against its manifest. A record that fails is rejected with a reason, and the published view stays as it was.

**Fixes found by real data.** The importer keeps the marker file open while it reads and compares the bytes of every part before and after, so a batch that changed during the read stays pending. The reader now hides a provisional visit when a batch visit of the same vessel at the same port has an inside interval that intersects it. A first rule compared `visit_id` only and missed visits whose identity had changed because a late message moved the first observation earlier. Reviews then found two more cases: several spellings of one ISO-8601 instant, and string ordering in date filters. Times are now parsed before comparison, and the engine's spelling is required for batch artifacts. On the deployed MongoDB, 0 of 4,548 stored provisional records were shown under the active 370-visit generation.

| Level | What it covers | Result |
|---|---|---|
| Unit | Serving rules, importer, dashboard, analytics, engine, dirty-data scenarios | in the full suite |
| Integration, real MongoDB | Publication races, invalid input, a killed publisher and its recovery | 29 passed |
| Integration, deployed k3s | Reader and writer roles, refused writes, the published generation | 2 passed |
| End to end | One real day through engine, Kafka, MongoDB and dashboard, locally and on k3s | counts equal at every step |
| Full suite | `PYTHONPATH=src:. python -m pytest -q` | 298 passed, 32 skipped (need live services), 0 failed |

**Performance tests.** Importing one real day of updates took 350.9 s, and the retry reused all 49 receipts in 13.3 s. Median query times on a local server were 1–2 ms for visits and under 1.3 ms for the summary. For the 1 January all-port batch, MongoDB, the manifest, `/api/visits` and `/api/summary` each counted 20,487 visits.

## Key Takeaways

- **Validation.** Validate invariants, not just totals. Recomputing `visit_id`, span and censoring per record catches what a count cannot.
- **Integration testing.** Run on real data at full size. The replacement bug passed every synthetic test and appeared only with 20,375 real provisional visits.
- **Unit testing.** Never dismiss an intermittent failure as noise. The flaky test exposed a real race in change detection.
- **Testing failure paths.** Test retries, races, a killed publisher and a rewritten batch, each with an expected database state afterwards.
- **Limits.** The planned human review of sampled visits was not done, so the accuracy of visits against real vessel movements is not measured.
