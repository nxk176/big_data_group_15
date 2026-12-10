# Lesson 13: Which ports behave alike, and how vessels move between them

Topic: Advanced Analytics.

Author: Nguyen Quang Huy (serving and analytics). Drafted by Nguyen Xuan Khai from the analytics evidence. Evidence: [analytics run, 14 days](../evidence/analytics-2024-01-02_15.json), [join comparison](../evidence/joins-2024-01-02_15/results.json), [serving and analytics guide](../serving_analytics_guide.md).

## Problem Description

The visit table says where each vessel stayed and for how long. It does not say how ports differ from each other, how vessels move between them, or which days were unusual.

The analytic questions were:

- Do ports fall into groups with different visit behaviour (KMeans on port profiles)?
- How do vessels move between ports (a port-transition graph)?
- Which daily arrival counts stand out from recent days (time series)?

The difficulty was data. With two ports, Los Angeles and Long Beach, a clustering of ports is meaningless. A model fitted on too few samples still produces output that looks like a result.

## Approaches Tried

| Approach | Result and trade-off |
|---|---|
| A synthetic generator, 1,979 visits over 12 ports with chosen profiles | KMeans picked k = 2 (silhouette 0.578, seed agreement 1.00). It proves the pipeline and the evaluator work, and it describes nothing real |
| Real two-port data with a usable-sample gate (at least 10 ports, each with at least 20 complete reconciled visits) | The gate refused to fit (`insufficient_data`) instead of clustering two points |
| Custom aggregates as a pandas grouped-aggregate UDF | Needed Apache Arrow, which failed on Java 21 with Spark 3.5. They were rewritten as zero/merge/finish folds that run in the JVM and are checked against Python values |
| GraphFrames as a hard dependency | Fragile to install (a Maven package and a Python package). It is optional: without it the runner reports DataFrame transition metrics and the reason |
| One day, every port (20,487 visits) | 58 ports passed the gate and the graph had 458 transition edges. Enough to run, but one day is a thin basis |

## Final Solution

**Fourteen days, every port.** The final run used the 14-day all-port batch: 276,691 visits from 98,683,129 observations of 17,482 vessels. It ran on Spark 3.5.7, `local[2]`, with a 1 GB driver heap. It took 108.6 s in total: MLlib 28.6 s, joins 12.6 s, graph 12.1 s, statistics 11.7 s.

**MLlib KMeans on port profiles.**

- 133 ports passed the gate, with 66,289 complete reconciled visits.
- Seven features per port, standardized: median span, median absolute deviation of span, censored share, long-gap share, night-arrival share, visits per vessel, mean observations per visit.
- k ∈ {2, 3, 4}, three seeds each, chosen by mean silhouette, with stability measured as seed agreement:

| k | Mean silhouette | Seed agreement |
|---|---:|---:|
| 2 | 0.477 | 0.92 |
| 3 | 0.477 | 0.86 |
| **4** | **0.506** | 0.89 |

| Cluster (k = 4) | Ports | Median stay | Censored share | Long-gap share |
|---|---:|---:|---:|---:|
| Short stays | 55 | 48 min | 0.33 | 0.21 |
| Medium stays | 20 | 85 min | 0.58 | 0.41 |
| Gappy, often censored | 35 | 115 min | 0.87 | 0.75 |
| Long stays | 23 | 415 min | 0.74 | 0.56 |

The clusters describe port profiles in these fourteen days: short-stay ports, long-stay ports, and ports where coverage gaps dominate. They are not official port categories.

**GraphFrames on transitions.**

- Vertices are ports and edges are consecutive visits of one vessel: 247 ports, 1,570 directed port pairs, 259,209 consecutive visit pairs.
- 76% of the pairs return to the same port, mostly repeated observations of vessels that stay.
- The busiest cross-port pair (port 2398 → 2393) had 2,207 transitions.
- Strongly connected components: 26; one holds 220 ports and 6 ports are isolated.
- PageRank, unweighted (one edge per port pair), ranks port 2417 highest.
- The edge and component counts were checked independently by a Python tally and a two-pass depth-first traversal.

**Joins: three plans compared on the same 14 days.** Visits were joined with the port and vessel tables (247 ports, 17,482 vessels). Adaptive execution and automatic broadcast were turned off, so each plan is the one requested. There were 6 timed rounds in permuted order, and all three plans gave the same 276,691 rows and the same hash over every column.

| Plan | Joins in the physical plan | Median |
|---|---|---:|
| Sort-merge both | 2 sort-merge | 0.73 s |
| Broadcast ports | 1 broadcast hash + 1 sort-merge | 0.32 s |
| Broadcast both | 2 broadcast hash | 0.21 s |

Broadcasting the two small tables removes both shuffles and is about 3.5 times faster.

**Other techniques in the same runner.**

- Window functions: `lag`, `lead`, `row_number`, rolling average, `dense_rank`.
- Pivot and `unpivot`, checked to preserve totals.
- A Python UDF that buckets visit durations.
- JVM custom aggregates for censored share and median absolute deviation.
- Descriptive statistics: quantiles, skewness, correlation.
- A daily arrival series with a seven-day trailing baseline: a day is flagged when |z| ≥ 2 after seven prior days with positive variation.

## Key Takeaways

- **Gate a model on its sample size.** The same code gave meaningless output on two ports and an interpretable one on 133. The gate made the difference explicit instead of hiding it.
- **Report stability, not only the best score.** k = 4 has the best silhouette (0.506), but the margin over k = 2 is small, and seed agreement (0.89–0.92) shows how much the grouping depends on the seed.
- **Broadcast small dimension tables.** Removing the shuffles gave 3.5 times on 276,691 rows, with equal output proven by hash.
- **Prefer JVM-side aggregates to Python UDFs when they can be expressed.** They avoid the Arrow dependency and its Java-version failures.
- **Limits.** These are fourteen days of one month on one machine. The graph counts adjacency in time, not routes. PageRank is unweighted. The time-series flags are review cases, not anomalies proven by an external source. The daily series fills a missing day with zero arrivals between a port's first and last arrival day, and leaves out empty days before and after. A zero can therefore be a coverage gap, such as the source gap on 12 January, rather than a day without visits.
