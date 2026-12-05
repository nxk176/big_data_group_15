"""The demo's read-only Spark SQL query over a validated batch artifact."""
from __future__ import annotations

import time
from pathlib import Path

from harbortrace.analytics import visits_frame
from harbortrace.serving import ValidationError


class PortRanking:
    def __init__(self, spark, directory: Path, manifest: dict):
        self.spark = spark
        self.info = {"run_id": manifest["run_id"], "input_rows": manifest["visit_count"],
                     "synthetic": manifest["synthetic"], "visits_sha256": manifest["visits_sha256"]}
        self.frame = visits_frame(spark, path=str((directory / manifest["visits_file"]).resolve()))

    def run(self, status: str) -> dict:
        from pyspark.sql import functions as F

        if status not in ("all", "candidate", "reconciled"):
            raise ValidationError("status must be all, candidate or reconciled")
        started = time.perf_counter()
        frame = self.frame if status == "all" else self.frame.where(F.col("status") == status)
        ranked = (frame.groupBy("port_id")
                  .agg(F.count("*").alias("visits"), F.countDistinct("mmsi").alias("vessels"))
                  .orderBy(F.desc("visits"), "port_id").limit(5))
        rows = [row.asDict() for row in ranked.collect()]
        return {**self.info, "status": status, "ports": rows, "elapsed_seconds": round(time.perf_counter() - started, 3),
                "application_id": self.spark.sparkContext.applicationId, "master": self.spark.sparkContext.master,
                "spark_version": self.spark.version}
