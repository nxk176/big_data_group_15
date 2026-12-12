# Lesson 3: Provisional visits from late and repeated messages

Topic: Stream Processing.

Evidence: [processing engine guide](../processing_engine.md) (streaming, late arrivals, killed job, fourteen days, delivery guarantees), [k3s deployment](../deploy_k3s.md).

## Problem Description

The speed layer of the Lambda architecture publishes **provisional** visits while replay messages arrive, before the batch layer has the complete day. Its input is a historical replay. Messages are out of order across vessels, some are resent copies, and some arrive late. The input comes from Kafka (4 partitions, key `mmsi`) or from half-hour JSONL files.

The stream has four problems to solve:

- **State.** A visit depends on a vessel's ordered history, so each vessel needs state across microbatches. That state must stay bounded: a ship moored for weeks reports thousands of times.
- **Windowing and lateness.** We must decide when an observation is final enough to feed the visit logic. Waiting longer is more correct and less fresh.
- **Exactly-once.** A retried microbatch, a resent message or a restarted driver must not change the provisional view twice.
- **Recovery.** A killed job must resume without losing or repeating updates.

If any of these fail, the dashboard shows wrong or duplicated visits, or the job dies on a long-staying vessel.

## Approaches Tried

| Approach | Trade-off and result |
|---|---|
| Prototype: keep every message per vessel in state, fail above 5,000 messages, write to MongoDB from the job | State grew with history and a busy vessel stopped the job. Direct writes left no idempotent boundary between a retried batch and the database |
| Event-time windows (`window`, `session_window`) | Considered, not used. A visit needs entry and exit confirmation over a variable span, not one aggregate per window. A session gap cannot express "10 minutes inside confirms entry" |
| Watermark 5, 10, 30 and 60 min, 2% of messages delayed by 60 min (`engine_experiments.py late`) | 5 min: 3,945 messages dropped, 216 visits wrong until batch corrects them. 10 min: 3,199 and 211. 30 min: 0 and 0, but only 362 of 370 visits visible at the end and a buffer of 10,748. 60 min: 0 and 0, 355 visible, buffer 16,179 |
| Storing the running `source_digest` as a `hashlib` object | Not possible: the state store cannot serialize it |
| Building the end-of-run report from a list of all updates | Ran the machine out of memory twice after the 14-day stream had committed its last microbatch (4,619,326 updates) |

## Final Solution

**State management.** The query uses `applyInPandasWithState` grouped by `mmsi`, with `GroupStateTimeout.EventTimeTimeout`, output mode `append` and a watermark of 10 minutes. Each vessel's state holds two parts:

- a **buffer** of observations newer than the watermark, whose order may still change;
- **constant-size visit machines**, kept only for ports where the vessel has an open visit (`VesselTracker`) and fed only with observations the watermark has passed, in batch order.

Released observations are discarded. If a buffer exceeds 5,000 observations, its oldest observations are released early and counted as `forced`. A timer wakes the vessel when its oldest buffered observation becomes releasable. A second timer removes its state when the watermark passes the vessel's last observation by more than 30 minutes. The digest is a resumable SHA-256 whose intermediate state is stored as bytes. It is checked against `hashlib`. A synthetic vessel reporting 20,000 times inside one port keeps under 8 KB of state.

**Windowing and lateness.** There is no fixed time window: each vessel's state is kept until the watermark (the latest event time seen, minus the allowed delay) passes it. An observation becomes final once the watermark passes it. One that arrives after its vessel has been released past it is dropped and counted as `late`. The batch layer reads the full retained input and replaces those visits, which is the Lambda reconciliation. The default, 10 minutes, equals the entry and exit confirmation time. With a 10-minute watermark, the 20-minute-delayed messages in the late test were never dropped, because a vessel is released one microbatch behind the watermark.

**Exactly-once scope.** The guarantee is *effectively once for the provisional view*. It is built from four stages:

- **Source.** The checkpoint records the Kafka offsets of each microbatch before it runs.
- **State.** The state is versioned per batch. A message already in the buffer counts as a duplicate, and one at or before the processed frontier counts as late. Neither changes the state.
- **Sink.** `foreachBatch` output is at-least-once: a retried batch rewrites the same updates.
- **Serving.** Serving applies each `(cohort_id, seq)` once. It ignores a repeat with the same content and rejects an older `seq`.

The full table is in the [processing engine guide](../processing_engine.md#delivery-guarantees-exactly-once-scope).

**Recovery.** We sent SIGKILL to the driver, the JVM and the Python workers after 20 of the 49 microbatches, then restarted the same command. It finished with 49 microbatches and 6,274 updates. These were identical to an uninterrupted run apart from `emitted_at`, and no `(cohort_id, seq)` was repeated. A second, unplanned test came from the all-port day: the job was stopped for memory after 3 microbatches and resumed with every message accepted exactly once. The end-of-run report now streams one microbatch directory at a time (`streaming.iter_updates`). The 14-day comparison then ran at 3.4 GB peak memory, in 6 minutes.

| Run | Microbatches | Accepted / duplicates / late | Updates | Against batch |
|----------------|---------------:|---------------|-----------:|-----------------------------------------|
| 1 Jan, 2 ports, files | 49 | 235,713 / 500 / 0 | 6,274 | 370 same `visit_id`s; 235 identical, 135 explained, 0 unexplained |
| 1 Jan, 2 ports, Kafka | 49 | 235,713 / 500 / 0 | – | same 370 `visit_id`s |
| 1 Jan, 2 ports, Kafka on k3s | 13 | 235,713 / 0 / 0 | 1,664 | 238 identical, 132 explained, 0 unexplained; second import: 0 applied, 13 reused |
| 1 Jan, 368 ports, files | 49 | 7,293,107 / 0 / 0 | 323,353 | 12,477 identical, 0 unexplained |
| 2–15 Jan, 368 ports, files | 672 | 98,683,129 / 0 / 0 | 4,619,326 | 222,628 identical; 47,384 end flag, 6,506 later data, 110 start later, 63 exit pending; **0 unexplained** (earlier rule, see below) |

**When a difference counts as explained.** Each class has its own rule, and anything else is `UNEXPLAINED`:

- *end flag or gap*: only `quality_flags` and `maximum_gap_seconds` differ, on a visit the batch also left open at the end of the input;
- *later data*: the batch has inside observations after the final watermark, only fields that later observations change differ (end bounds, counts, span, status, flags, source digest), and the stream holds fewer observations. Entry fields, vessel, port and rule must be equal;
- *exit pending*: same last inside observation, and only the exit bounds and flags differ;
- *start later*: the batch visit starts after the final watermark, so the stream could not have it.

Until 11 December the *later data* class accepted any field difference once the batch had observations after the watermark. A visit with a wrong entry and a late end would have been counted as explained. The rule was tightened and unit tests were added for each class. The comparison was then rerun on every stream output still on disk (`scripts/stream_recompare.py`): the 1 January two-port runs from files, from Kafka on k3s and from the 3 December check, and the 1 January all-port run. All four still have 0 unexplained visits (21,597 batch visits in total). The 14-day stream output was deleted after its run (63 GB), so its row keeps the classification of the earlier rule. A zero shows that every difference fits a named class with a cause in the input. It is not a check of the visits against real vessel movements, and that review was not done (Lesson 9).

**Output modes and event-time windows.** The visit query uses `append`, because a provisional update is a new version of a cohort, never a change to an emitted row. To compare the three output modes, `scripts/stream_output_modes.py` runs a second query on the same 1 January replay (48 half-hour files, one file per microbatch). It counts observations and distinct vessels per port in one-hour event-time windows, with the 10-minute watermark. Each mode wrote through `foreachBatch`, and its final table was compared with a static batch aggregation of the same files (48 port-hours):

| Output mode | Microbatches | Rows emitted | Final table against batch | Behaviour |
|---|---:|---:|---|---|
| `append` | 49 | 46 | 46 of 48 equal; the last hour of both ports not emitted | A window is emitted once, after the watermark passes its end. The last windows wait for data that never comes |
| `update` | 49 | 96 | 48 of 48 equal | Each window is emitted every time its counts change: here twice, once per half-hour file |
| `complete` | 48 | 1,200 | 48 of 48 equal | The whole table is emitted in every microbatch, so output grows with the table and state is never dropped |

`append` gives final rows only, which a downstream table can insert without updates. `update` gives the freshest counts but needs an upsert sink. `complete` suits a small dashboard table and does not scale with the number of windows ([results](../evidence/output-modes-2024-01-01/results.json)).

## Key Takeaways

- **Bounded state.** A watermark limits *when* data is final, not *how much* state a key holds. Release observations into constant-size state and add timers and a buffer cap, or one long-staying key decides the memory.
- **Lateness is a trade-off.** Losing under 2% of messages damaged more than half of the visits, because long visits contain many observations. A longer watermark costs freshness and buffer, not correctness. The batch layer is what makes a short watermark acceptable.
- **Exactly-once comes from the stages together.** Spark gives replayable sources and versioned state. The sink is at-least-once, so the consumer must be idempotent on a stable key.
- **Test recovery.** Kill the job for real and compare the output field by field. Also make every step after the stream as bounded as the stream itself: the report, not the query, was what failed at 14 days.
- **Limits.** Lesson 5 reports message counts per Kafka partition. We did not measure how that imbalance affected streaming latency or throughput. We tested late arrivals and driver crashes using files. Executor loss during streaming and live arrival rates remain untested, so the 10-minute watermark delay still needs validation against real arrivals.
