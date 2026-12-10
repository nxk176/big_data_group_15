#!/usr/bin/env python3
"""Partition pruning and bucketing on the canonical observations, measured with saved physical plans.

Partition pruning: the canonical data is written partitioned by day (as spark_prepare.py publishes it)
and as one flat copy. A three-day query is run on both; the scan metrics show how many partitions and
files Spark actually read.

Bucketing: observations and the completed-batch visits are joined on mmsi with broadcast joins
disabled (a sort-merge join). Once from plain Parquet, where both sides are shuffled, and once from
tables bucketed and sorted by mmsi into the same number of buckets, where the plan has no Exchange.
The join results must be equal.

Example (two core ports, 2-15 January 2024):
  PYTHONPATH=src python scripts/storage_layout_experiment.py \
    --canonical /path/to/canonical --visits data/engine/core-2024-01-02_15/visits.jsonl \
    --output data/experiments/storage-layout-2024-01-02_15
"""
from __future__ import annotations

import argparse
import json
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def scan_metrics(frame) -> tuple[list[dict], str]:
    """Run the frame and return the metrics of every file scan plus the executed plan."""
    start = time.perf_counter()
    rows = frame.collect()
    seconds = time.perf_counter() - start
    plan = frame._jdf.queryExecution().executedPlan()
    if plan.nodeName() == "AdaptiveSparkPlan":
        plan = plan.executedPlan()
    scans = []
    leaves = plan.collectLeaves()
    for i in range(leaves.length()):
        leaf = leaves.apply(i)
        if "Scan" not in leaf.nodeName():
            continue
        metrics = leaf.metrics()
        item = {"node": leaf.nodeName()}
        for key in ("numPartitions", "numFiles", "filesSize", "numOutputRows"):
            if metrics.contains(key):
                item[key] = int(metrics.apply(key).value())
        scans.append(item)
    return [r.asDict() for r in rows], scans, seconds, plan.toString()


def count_nodes(plan: str, name: str) -> int:
    return sum(1 for line in plan.splitlines() if line.lstrip(" +-:*(0123456789)").startswith(name))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--canonical", type=Path, required=True,
                        help="Directory of daily canonical Parquet files (ais-YYYY-MM-DD-regional.parquet)")
    parser.add_argument("--visits", type=Path, required=True, help="visits.jsonl of a completed batch artifact")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--from-day", default="2024-01-05")
    parser.add_argument("--to-day", default="2024-01-07")
    parser.add_argument("--buckets", type=int, default=8)
    parser.add_argument("--master", default="local[4]")
    args = parser.parse_args()

    if args.output.exists():
        parser.error(f"{args.output} exists; choose a new output directory")
    work = args.output / "work"
    spark = (SparkSession.builder.master(args.master).appName("harbortrace-storage-layout")
             .config("spark.sql.warehouse.dir", str((work / "warehouse").resolve()))
             .config("spark.sql.shuffle.partitions", str(args.buckets))
             .config("spark.sql.autoBroadcastJoinThreshold", "-1")   # force a sort-merge join
             .config("spark.sql.sources.bucketing.enabled", "true")
             .config("spark.sql.adaptive.enabled", "false")  # a fixed plan whose scan metrics can be read
             .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")  # day stays a string
             .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    files = sorted(str(p) for p in args.canonical.glob("ais-2024-*-regional.parquet"))
    if not files:
        parser.error(f"no canonical files in {args.canonical}")
    observations = (spark.read.parquet(*files)
                    .withColumn("day", F.substring("event_time", 1, 10))
                    .select("mmsi", "event_time", "day", "assignment", "sog", "logical_id"))
    by_day, flat = work / "by_day", work / "flat"
    observations.write.partitionBy("day").parquet(str(by_day))
    observations.repartition(len(files)).write.parquet(str(flat))
    result: dict = {"created_at": datetime.now(timezone.utc).isoformat(), "inputs": files,
                    "visits": str(args.visits), "master": args.master}

    # ---------------------------------------------------------------- partition pruning
    def day_query(path: Path):
        frame = spark.read.parquet(str(path))
        return (frame.where((F.col("day") >= args.from_day) & (F.col("day") <= args.to_day))
                .groupBy("day").agg(F.count("*").alias("observations"),
                                    F.countDistinct("mmsi").alias("vessels"))
                .orderBy("day"))

    pruning = {}
    for name, path in (("partitioned_by_day", by_day), ("flat", flat)):
        day_query(path).collect()  # warm the file listing and the JVM
        rows, scans, seconds, plan = scan_metrics(day_query(path))
        (args.output / f"plan-pruning-{name}.txt").parent.mkdir(parents=True, exist_ok=True)
        (args.output / f"plan-pruning-{name}.txt").write_text(plan, encoding="utf-8")
        partition_filters = [line.strip() for line in plan.splitlines() if "PartitionFilters" in line]
        pruning[name] = {"rows": rows, "scans": scans, "seconds": round(seconds, 2),
                         "partition_filters_in_plan": bool(partition_filters) and "PartitionFilters: []" not in plan}
    pruning["same_result"] = pruning["partitioned_by_day"]["rows"] == pruning["flat"]["rows"]
    pruning["query"] = f"day between {args.from_day} and {args.to_day}: observations and vessels per day"
    result["partition_pruning"] = pruning

    # ---------------------------------------------------------------- bucketing
    visits = (spark.read.json(str(args.visits))
              .where(F.col("status") == "reconciled")
              .select("mmsi", "port_id", "visit_id"))
    spark.sql("DROP TABLE IF EXISTS obs_bucketed")
    spark.sql("DROP TABLE IF EXISTS visits_bucketed")
    start = time.perf_counter()
    (spark.read.parquet(str(flat)).write.bucketBy(args.buckets, "mmsi").sortBy("mmsi")
     .mode("overwrite").saveAsTable("obs_bucketed"))
    visits.write.bucketBy(args.buckets, "mmsi").sortBy("mmsi").mode("overwrite").saveAsTable("visits_bucketed")
    bucket_write_seconds = time.perf_counter() - start
    visits_path = work / "visits_plain"
    visits.write.parquet(str(visits_path))

    def join_query(obs, vis):
        return (obs.join(vis, "mmsi")
                .groupBy("port_id").agg(F.count("*").alias("observation_visit_pairs"),
                                        F.countDistinct("mmsi").alias("vessels"))
                .orderBy("port_id"))

    bucketing = {"buckets": args.buckets, "bucket_write_seconds": round(bucket_write_seconds, 2)}
    cases = {"plain_parquet": (lambda: spark.read.parquet(str(flat)), lambda: spark.read.parquet(str(visits_path))),
             "bucketed_tables": (lambda: spark.table("obs_bucketed"), lambda: spark.table("visits_bucketed"))}
    for name, (obs, vis) in cases.items():
        join_query(obs(), vis()).collect()  # warm-up
        timings, rows, plan = [], None, ""
        for _ in range(3):
            rows, _scans, seconds, plan = scan_metrics(join_query(obs(), vis()))
            timings.append(round(seconds, 2))
        (args.output / f"plan-join-{name}.txt").write_text(plan, encoding="utf-8")
        bucketing[name] = {"rows": rows, "seconds": timings,
                           "exchanges": count_nodes(plan, "Exchange"),
                           "sort_merge_joins": count_nodes(plan, "SortMergeJoin"),
                           "shuffle_exchanges_before_join": plan.count("Exchange hashpartitioning(mmsi")}
    bucketing["same_result"] = bucketing["plain_parquet"]["rows"] == bucketing["bucketed_tables"]["rows"]
    result["bucketing"] = bucketing

    (args.output / "results.json").write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
    spark.stop()
    shutil.rmtree(work)
    summary = {
        "pruning": {k: {"partitions_read": [s.get("numPartitions") for s in v["scans"]],
                        "files_read": [s.get("numFiles") for s in v["scans"]],
                        "seconds": v["seconds"]} for k, v in pruning.items() if isinstance(v, dict) and "scans" in v},
        "pruning_same_result": pruning["same_result"],
        "join": {k: {"seconds": v["seconds"], "exchanges": v["exchanges"]}
                 for k, v in bucketing.items() if isinstance(v, dict)},
        "join_same_result": bucketing["same_result"],
    }
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
