"""Why a serving database: one dashboard lookup on MongoDB against the same lookup with Spark.

The dashboard asks small questions ("visits at port P on day D", "visits of vessel M"). This script
answers the same questions twice for one batch artifact: through the serving reader on MongoDB
(indexed generation) and with Spark scanning the artifact as Parquet. It checks that both give
the same number of visits and reports the median latency of each.

Before running, import the artifact as an inactive generation, so the dashboard keeps its
active one:  python scripts/serving_import.py import <artifact> --no-activate
Then:        PYTHONPATH=src python scripts/serving_lookup_benchmark.py --artifact <artifact> --out <file.json>
The reader connection comes from HARBORTRACE_MONGO_READER_URI (or --mongo-uri).
"""
from __future__ import annotations

import argparse
import json
import os
import random
import statistics
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from harbortrace import serving


def lookups(visits: list[dict], count: int, seed: int) -> list[dict]:
    rng = random.Random(seed)
    port_days = Counter((v["port_id"], v["first_inside"][:10]) for v in visits)
    busy = sorted(port_days, key=lambda key: (-port_days[key], key))[: max(count * 5, 50)]
    vessels = sorted({v["mmsi"] for v in visits})
    chosen = [{"kind": "port_day", "port_id": p, "day": d} for p, d in rng.sample(busy, min(count, len(busy)))]
    chosen += [{"kind": "vessel", "mmsi": m} for m in rng.sample(vessels, min(count, len(vessels)))]
    return chosen


def mongo_query(query: dict) -> serving.VisitQuery:
    if query["kind"] == "vessel":
        return serving.VisitQuery(mmsi=query["mmsi"], limit=200)
    start = datetime.fromisoformat(query["day"]).replace(tzinfo=timezone.utc)
    return serving.VisitQuery(port_id=query["port_id"], start=start.isoformat(),
                              end=(start + timedelta(days=1)).isoformat(), limit=200)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--mongo-uri", default=os.environ.get("HARBORTRACE_MONGO_READER_URI"))
    parser.add_argument("--database", default="harbortrace")
    parser.add_argument("--queries", type=int, default=10, help="lookups of each kind")
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--seed", type=int, default=20261212)
    args = parser.parse_args()
    if not args.mongo_uri:
        raise SystemExit("Set HARBORTRACE_MONGO_READER_URI or --mongo-uri")

    artifact = serving.load_artifact(args.artifact)
    generation_id = artifact.generation_id
    db = serving.connect(args.mongo_uri, args.database, read_only=True)
    generation = db[serving.GENERATIONS].find_one({"_id": generation_id, "status": "complete"})
    if generation is None:
        raise SystemExit(f"generation {generation_id} is not loaded; import it with --no-activate first")
    reader = serving.Reader(db)
    queries = lookups(list(artifact.visits), args.queries, args.seed)

    from pyspark.sql import SparkSession, functions as F
    spark = (SparkSession.builder.master(args.master).appName("harbortrace-lookup-benchmark")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    # One Parquet copy per generation, so a copy of another artifact is never reused.
    parquet = args.out.parent / f"{args.out.stem}-{generation_id[:16]}.parquet"
    if not parquet.exists():
        spark.read.json(str(args.artifact / "visits.jsonl")).write.parquet(str(parquet))

    rows = []
    for query in queries:
        q = mongo_query(query)
        started = time.perf_counter()
        result = reader.visits(q, generation_id)
        mongo_ms = (time.perf_counter() - started) * 1000
        started = time.perf_counter()
        frame = spark.read.parquet(str(parquet))
        if query["kind"] == "vessel":
            frame = frame.filter(F.col("mmsi") == q.mmsi)
        else:
            frame = frame.filter((F.col("port_id") == q.port_id) & (F.col("first_inside") >= q.start[:19])
                                 & (F.col("first_inside") < q.end[:19]))
        # Same work as the MongoDB reader: the total and the first 200 rows in the same order.
        spark_count = frame.count()
        frame.orderBy("first_inside", "mmsi", "port_id").limit(200).collect()
        spark_ms = (time.perf_counter() - started) * 1000
        rows.append({**query, "mongo_total": result["total"], "spark_total": spark_count,
                     "mongo_ms": round(mongo_ms, 2), "spark_ms": round(spark_ms, 1)})
        print(f"{query['kind']:<8} {query.get('port_id') or query.get('mmsi'):>10} {query.get('day', ''):<10} "
              f"mongo {result['total']:>4} in {mongo_ms:7.1f} ms   spark {spark_count:>4} in {spark_ms:8.1f} ms")
    spark.stop()

    agree = all(r["mongo_total"] == r["spark_total"] for r in rows)
    summary = {"artifact": artifact.manifest.get("run_id"), "generation_id": generation_id,
               "visits": len(artifact.visits), "queries": len(rows), "same_counts": agree,
               "mongo_median_ms": round(statistics.median(r["mongo_ms"] for r in rows), 2),
               "spark_median_ms": round(statistics.median(r["spark_ms"] for r in rows), 1),
               "spark_master": args.master, "rows": rows,
               "measured_at_utc": datetime.now(timezone.utc).isoformat()}
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(f"\nmedian: MongoDB {summary['mongo_median_ms']} ms, Spark {summary['spark_median_ms']} ms; "
          f"same counts: {agree}")
    return 0 if agree else 1


if __name__ == "__main__":
    raise SystemExit(main())
