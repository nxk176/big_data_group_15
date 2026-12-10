#!/usr/bin/env python3
"""Structured Streaming output modes on the replay: append, update and complete, side by side.

The query counts observations and distinct vessels per port in one-hour event-time windows, with
the engine's 10-minute watermark. The same replay files are streamed three times, once per output
mode, through foreachBatch, which records what each microbatch emits. The result of each mode is
then compared with a static batch aggregation of the same files:

- append emits a window once, after the watermark has passed its end; windows still open when the
  input ends are not emitted, and messages later than the watermark are dropped;
- update emits, in every microbatch, only the windows whose counts changed;
- complete emits the whole result table in every microbatch, so its output grows with the table.

Example (1 January 2024, two core ports, 48 half-hour replay files):
  PYTHONPATH=src python scripts/stream_output_modes.py --source data/replay/pilot-2024-01-01 \
    --output data/experiments/output-modes-2024-01-01
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

SCHEMA = T.StructType([
    T.StructField("mmsi", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("assignment", T.StringType()),
])


def windowed_counts(frame, lateness: str, window: str):
    parsed = (frame.select(F.from_json("value", SCHEMA).alias("m")).select("m.*")
              .withColumn("event_ts", F.to_timestamp("event_time"))
              .where(F.col("assignment").isNotNull()))
    if lateness:
        parsed = parsed.withWatermark("event_ts", lateness)
    return (parsed.groupBy(F.window("event_ts", window).alias("w"), F.col("assignment").alias("port_id"))
            .agg(F.count("*").alias("observations"), F.approx_count_distinct("mmsi").alias("vessels"))
            .select(F.col("w.start").cast("string").alias("window_start"), "port_id", "observations", "vessels"))


def key(row: dict) -> tuple:
    return row["window_start"], row["port_id"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", type=Path, required=True, help="Directory of JSONL replay files")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--files-per-trigger", type=int, default=4)
    parser.add_argument("--lateness", default="10 minutes")
    parser.add_argument("--window", default="1 hour")
    parser.add_argument("--master", default="local[4]")
    args = parser.parse_args()
    if args.output.exists():
        parser.error(f"{args.output} exists; choose a new output directory")
    args.output.mkdir(parents=True)

    spark = (SparkSession.builder.master(args.master).appName("harbortrace-output-modes")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    static = windowed_counts(spark.read.text(str(args.source)), "", args.window)
    expected = {key(r.asDict()): r.asDict() for r in static.collect()}

    result: dict = {"created_at": datetime.now(timezone.utc).isoformat(), "source": str(args.source),
                    "files": len(list(args.source.glob("*.jsonl"))), "files_per_trigger": args.files_per_trigger,
                    "watermark": args.lateness, "window": args.window, "static_rows": len(expected), "modes": {}}
    for mode in ("append", "update", "complete"):
        emitted: list[list[dict]] = []

        def collect(frame, batch_id, sink=emitted):
            sink.append([r.asDict() for r in frame.collect()])

        stream = spark.readStream.option("maxFilesPerTrigger", args.files_per_trigger).text(str(args.source))
        start = time.perf_counter()
        query = (windowed_counts(stream, args.lateness, args.window).writeStream.outputMode(mode)
                 .option("checkpointLocation", str(args.output / "checkpoints" / mode))
                 .foreachBatch(collect).trigger(availableNow=True).start())
        query.awaitTermination()
        seconds = time.perf_counter() - start

        final: dict[tuple, dict] = {}
        if mode == "complete":
            final = {key(r): r for r in (emitted[-1] if emitted else [])}
        else:
            for batch in emitted:
                for row in batch:
                    final[key(row)] = row  # append emits each key once; update keeps the latest value
        exact = sum(1 for k, row in final.items() if expected.get(k) == row)
        result["modes"][mode] = {
            "microbatches": len(emitted),
            "rows_emitted_per_batch": [len(b) for b in emitted],
            "rows_emitted_total": sum(len(b) for b in emitted),
            "final_rows": len(final),
            "final_rows_equal_to_static": exact,
            "static_rows_not_emitted": len(set(expected) - set(final)),
            "last_window_emitted": max((k[0] for k in final), default=None),
            "seconds": round(seconds, 1),
        }
    result["last_static_window"] = max(k[0] for k in expected)
    (args.output / "results.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    spark.stop()
    print(json.dumps({m: {k: v for k, v in r.items() if k != "rows_emitted_per_batch"}
                      for m, r in result["modes"].items()}, indent=2))
    print("static rows", result["static_rows"], "last static window", result["last_static_window"])


if __name__ == "__main__":
    main()
