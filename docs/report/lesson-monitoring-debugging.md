# Lesson 7: A driver that died after its last batch

Topic: Monitoring & Debugging.

Author: Nguyen Xuan Khai. Evidence: [processing engine guide](../processing_engine.md#monitoring) (monitoring, fourteen days, throughput), [k3s deployment](../deploy_k3s.md). Service-side health and audit (MongoDB, dashboard `/healthz`) are in [Lesson 9](lesson-data-quality-testing.md) and [Lesson 12](lesson-fault-tolerance-mongodb.md).

## Problem Description

The engine's long runs (the 14-day stream ran for about 1 h 46 min, and its replay preparation for 29 min) went unattended on a laptop. Several failures happened at points where the usual tools could not see them:

- After the last microbatch had committed, the 14-day stream driver ran out of memory twice. Spark's in-memory progress (per-batch time, state size) died with it. That progress existed only in the driver and in the Spark UI.
- A stream that is merely slow and one that is stuck look the same from outside.
- A provisional visit that differs from batch can be an engine bug or expected behaviour (later data, an exit not yet confirmed). Hundreds of thousands of visits cannot be checked by eye.

Each of these had to be visible after the fact, on a machine without a monitoring stack: numbers that survive a crash, a warning when progress stops, logs from every process in one place, and a way to explain each difference.

## Approaches Tried

| Approach | Trade-off and result |
|---|---|
| Spark UI (`--spark-ui`, port 4040) | Good for one live run's stages and tasks. It closes with the driver, so after the 14-day crash nothing was left |
| `StreamingQuery.recentProgress` written into `report.json` at the end of the run | Accurate, but written only when the run ends normally: lost in both crashes |
| Watching directories and `/usr/bin/time` resident memory by hand | Showed that something was wrong (memory, a missing directory). It gave no thresholds, no history and no single place to look |

## Final Solution

**Metrics from durable files.** `scripts/engine_monitor.py <stream output>` reads only what the query already writes:

- `checkpoint/offsets/<n>` gives the start time, watermark and source offsets;
- `checkpoint/commits/<n>` gives the end time;
- `metrics/batch=<n>` gives accepted, late, duplicates, invalid, buffered and updates.

With `--kafka-bootstrap` it also reports consumer lag (topic high offsets minus planned offsets). It works beside a running query (`--follow`), after it ends, and after the driver dies.

**Alerts with thresholds.** The monitor raises these alerts:

- `batch_seconds`: one microbatch took more than 120 s;
- `late_ratio` and `invalid_ratio`: late messages above 1%, or invalid messages above 0.1%, of a batch's accepted messages;
- `buffered`: more than 500,000 observations held in state;
- `watermark_stuck`: no watermark progress for 5 batches that had input;
- `kafka_lag`: more than 1,000,000 messages in Kafka not yet read;
- `stall` (critical): a planned batch has not committed after 300 s.

Each limit can be changed with `--threshold NAME=VALUE`. A critical alert makes a single report exit with status 2, so a script or a scheduler can react to it.

**Log aggregation.** `--logs DIR` counts WARN and ERROR lines in every `*.log` of a run and keeps the last errors. Every committed batch and every new alert is appended once to one JSON-lines event file. The run's history stays in one place even after a crash. In the demo, `demo_end_to_end.sh monitor` runs it on the end-to-end output.

| Run | What the monitor reported |
|---|---|
| 1 Jan end-to-end, local services | 13 microbatches, 235,713 accepted, 0 late, 1,665 updates, mean batch 2.3 s, slowest 6.1 s, no alerts |
| Same run, `--threshold batch_seconds=5` | the expected warning for batch 0 (6.1 s) |
| 1 Jan on k3s, Kafka source | Kafka lag 0, mean batch 2.8 s, slowest 8.4 s, no alerts |

**Root-cause analysis**, as recorded in the guides:

| Symptom | How it was traced | Cause and fix |
|---|---|---|
| 14-day stream driver ran out of memory after the last commit | All 672 commits were present, so the failure came after the query | The report built a list of 4.6 million updates. Fixed with `iter_updates`, one microbatch at a time: 3.4 GB peak, 6 min |
| All-port stream 30 times slower than batch | `cProfile` on the state function, then the Spark plan of the sink | Pure-Python SHA-256 plus `coalesce(1)` serializing the state step. Fixed: 305 s → 93–97 s on the same sample (see [Lesson 6](lesson-performance-optimization.md)) |
| Streaming differs from batch | Every batch visit classified by a rule into an explained class | 222,628 identical; 47,384 end flag, 6,506 later data, 110 start later, 63 exit pending; **0 unexplained** |
| 14-day two-port parity: 17 visits differ | Field-by-field diff of the 17 | Only context fields differ: the all-port data shows the vessel's next position outside the region. Expected |
| Replay preparation produced 671 files, not 672 | Count of canonical observations per half-hour | The source has no observation on 12 Jan 10:30–11:00 UTC (7,113 in the half-hour before, against about 150,000 normally): a gap in the source, not in our code |
| k3s `spark-python-deps` Job never finished | Pod log: `Network is unreachable` | WSL mirrored networking breaks pod egress. Packages are installed from the node; recorded in the deployment guide |

## Key Takeaways

- **Monitor from durable state.** The checkpoint and the per-batch metrics survive the driver; the UI and in-memory progress do not. A monitor that reads files also works after the failure it should explain.
- **Thresholds need context.** Use ratios for late and invalid messages, and treat "no commit while a batch is planned" as the critical stall signal. One slow batch is only a warning.
- **Classify differences.** Turn "different" into named, explainable classes and drive "unexplained" to zero. That converted a 276,691-visit comparison into one number to check.
- **Check counts before suspecting code.** The 12 January gap and the 17 parity differences were real data effects.
- **Limits.** There is no push notification (an alert is a printed line, an event and an exit status), no dashboard for these figures, and no executor-level metrics beyond the Spark UI. Infrastructure monitoring (HDFS `fsck`, Kafka accounting) is in [Lesson 1](lesson-data-ingestion.md) and [Lesson 11](lesson-fault-tolerance-hdfs-kafka.md).
