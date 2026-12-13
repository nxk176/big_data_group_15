# Lesson 3: Provisional visits from late and repeated messages

Topic: Stream Processing. Evidence: [processing engine guide](../processing_engine.md) (streaming, late arrivals, killed job, fourteen days, delivery guarantees).

## Problem Description

- **Context.** The speed layer publishes provisional visits while replay messages arrive, before the batch layer has the complete day. The input comes from Kafka (4 partitions, key `mmsi`) or from half-hour JSONL files. Messages are out of order across vessels, some are resent copies, and some arrive late.
- **Challenges.** Each vessel needs state across microbatches, yet a ship moored for weeks reports thousands of times. We must decide when an observation is final, and a retried microbatch or a restarted driver must not apply an update twice.
- **System impact.** If any of this fails, the dashboard shows wrong or duplicated visits, or the job dies on one long-staying vessel.

## Approaches Tried

| Approach | Trade-off and result |
|---|---|
| Keep every message per vessel in state and write to MongoDB from the job | State grew with history, a busy vessel stopped the job, and direct writes left no idempotent boundary |
| Event-time windows (`window`, `session_window`) for visits | Not used: a visit needs entry and exit confirmation over a variable span, which a session gap cannot express |
| Watermark 5, 10, 30 and 60 min, 2% of messages delayed by 60 min | 5 min: 3,945 messages dropped, 216 visits wrong until batch corrects them. 10 min: 3,199 and 211. 30 and 60 min: nothing dropped, but only 362 and 355 of 370 visits visible at the end, with larger buffers |

## Final Solution

**State management.** The query uses `applyInPandasWithState` grouped by `mmsi`, with an event-time timeout, output mode `append` and a 10-minute watermark. Each vessel keeps a buffer of observations newer than the watermark, whose order may still change, and constant-size visit machines fed only with released observations. A buffer above 5,000 observations releases its oldest ones early. Timers release a waiting vessel and remove its state 30 minutes after its last observation. In a synthetic test, one vessel reporting 20,000 times in one port used less than 8 KB of state.

**Windowing and lateness.** The watermark is the latest event time seen minus the allowed delay. An observation becomes final once the watermark passes it. One that arrives after its vessel has been released past it is dropped and counted as `late`, and the batch layer later replaces those visits. A short watermark therefore costs correctness only until batch arrives, while a long one costs freshness and memory.

**Exactly-once scope.** The guarantee is *effectively once for the provisional view*, built from four stages. The checkpoint records the Kafka offsets of a microbatch before it runs. The state is versioned per batch, and duplicates and late messages do not change it. The `foreachBatch` file sink is at-least-once. Serving applies each `(cohort_id, seq)` once and ignores a repeat.

**Recovery.** We sent SIGKILL to the driver, the JVM and the Python workers after 20 of 49 microbatches, then restarted the same command. It finished with 6,274 updates, identical to an uninterrupted run apart from `emitted_at`, and no `(cohort_id, seq)` was repeated.

| Run | Microbatches | Accepted / duplicates | Updates | Against batch |
|---|---:|---|---:|---|
| 1 Jan, 2 ports, Kafka on k3s (no seeded retries) | 13 | 235,713 / 0 | 1,664 | 238 identical, 132 explained, 0 unexplained; second import applied 0 |
| 1 Jan, 368 ports, files | 49 | 7,293,107 / 0 | 323,353 | 12,477 identical, 0 unexplained |
| 2–15 Jan, 368 ports, files | 672 | 98,683,129 / 0 | 4,619,326 | 222,628 identical, the rest in named classes, **0 unexplained** |

A difference is *explained* only when it fits a class with its own rule, such as "the batch has later observations, and only the fields those observations change differ". On 11 December this rule was tightened and every stream output still on disk was compared again: four runs, 21,597 batch visits, still 0 unexplained. The 14-day output had been deleted (63 GB), so its row keeps the earlier rule. A zero means every difference has a named cause in the input. It does not check visits against real vessel movements.

**Output modes.** A second query counts vessels per port in one-hour event-time windows on the same day. `append` emitted 46 rows, all correct, but not the last hour, which never closed. `update` emitted 96 rows and `complete` 1,200, and both ended equal to a batch aggregation (48 of 48). The visit query uses `append`, because a provisional update is a new version, never a change to an emitted row.

## Key Takeaways

- **State management.** A watermark limits *when* data is final, not *how much* state a key holds. Release observations into constant-size state and add timers and a buffer cap.
- **Windowing and lateness.** Losing under 2% of messages damaged more than half of the visits, because long visits contain many observations. The batch layer is what makes a short watermark acceptable.
- **Exactly-once.** It comes from the stages together. Spark gives replayable sources and versioned state; the sink is at-least-once, so the consumer must be idempotent on a stable key.
- **Recovery.** Kill the job for real and compare the output field by field. The report after the stream, not the query, failed at 14 days (Lesson 7).
- **Limits.** Lesson 5 reports message counts per Kafka partition, but we did not measure how that imbalance affects streaming. The late and kill tests used files, executor loss during streaming was not tested, and replays ran at full speed, so the 10-minute watermark is not yet related to real arrival delays.
