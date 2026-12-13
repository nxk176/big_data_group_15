# Lesson 7: A driver that died after its last batch

Topic: Monitoring & Debugging. Evidence: [processing engine guide](../processing_engine.md#monitoring), [multi-node guide](../deploy_multinode.md).

## Problem Description

- **Context.** Long runs went unattended on a laptop: the 14-day stream ran for about 1 h 46 min, and its replay preparation for 29 min.
- **Challenges.** After the last microbatch had committed, the 14-day stream driver ran out of memory twice. Spark's in-memory progress (per-batch time, state size) died with it. A slow stream and a stuck one look the same from outside, and hundreds of thousands of stream–batch differences cannot be checked by eye.
- **System impact.** Without durable metrics, a failed run leaves no record of what happened.

## Approaches Tried

| Approach | Trade-off and result |
|---|---|
| Spark UI (port 4040) | Good for one live run, but it closes with the driver, so nothing was left after the crash |
| `recentProgress` written into a report at the end of the run | Accurate, but written only when the run ends normally: lost in both crashes |
| Watching directories and process memory by hand | Showed that something was wrong, with no thresholds and no history |

## Final Solution

**Metrics from durable files.** `scripts/engine_monitor.py` reads only what the query already writes: `checkpoint/offsets/<n>` (start time, watermark, offsets), `checkpoint/commits/<n>` (end time) and `metrics/batch=<n>` (accepted, late, duplicates, buffered, updates). With `--kafka-bootstrap` it also reports consumer lag. It works beside a running query, after it ends, and after the driver dies.

**Alerts.** Thresholds are set for batch time (above 120 s), late messages (above 1%), invalid messages (above 0.1%), buffered observations (above 500,000), a watermark stuck for 5 batches, and Kafka lag (above 1,000,000). A planned batch not committed after 300 s is a critical `stall`, and the report then exits with status 2 so that a script can react.

**Log aggregation.** `--logs DIR` counts WARN and ERROR lines in every log of a run, and every committed batch and new alert is appended once to one JSON-lines event file. For the cluster, the dashboard page `/cluster` reads the Kubernetes API, the Spark REST API and the NameNode's JMX every second, and shows executors, tasks and DataNodes per machine.

On the end-to-end run of 1 January the monitor reported 13 microbatches, 235,713 accepted, 0 late, a mean batch of 2.3 s and no alerts. On k3s with Kafka the lag was 0.

**Root-cause analysis.**

| Symptom | How it was traced | Cause and fix |
|---|---|---|
| 14-day driver out of memory after the last commit | All 672 commits were present, so the failure came after the query | The report built a list of 4.6 million updates; it now reads one microbatch at a time (3.4 GB peak, 6 min) |
| Stream 30 times slower than batch | `cProfile`, then the sink's plan | Pure-Python SHA-256 and `coalesce(1)` (Lesson 6) |
| 671 replay files instead of 672 | Observations per half-hour | The source has no data on 12 January 10:30–11:00 UTC: a gap in the source, not in our code |
| A worker took no tasks on the cluster | Pod DNS checks on each node | Pod routes were lost after a Tailscale restart; restarting the k3s agent fixes it, and `demo.sh check` now detects it |

## Key Takeaways

- **Metrics.** Monitor from durable state. The checkpoint and per-batch metrics survive the driver, while the UI and in-memory progress do not.
- **Alerts.** Use ratios for late and invalid messages, and treat "no commit while a batch is planned" as the critical signal. One slow batch is only a warning.
- **Root-cause analysis.** Check counts before suspecting code. The 12 January gap was a real data effect. Classifying every stream–batch difference turned a 276,691-visit comparison into one number to check.
- **Limits.** Alerts are printed lines, events and exit statuses, with no push notification. There is no metrics database such as Prometheus, and no executor-level metrics beyond the Spark UI.
