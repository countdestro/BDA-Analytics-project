"""Read an NSE Parquet sample from HDFS, summarize it with Spark, and write back."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[2]
INPUT = os.environ.get("HDFS_SAMPLE_PATH", "hdfs:///bda/raw/nse/year=2026/nse_2026.parquet")
OUTPUT = os.environ.get("HDFS_OUTPUT_PATH", "hdfs:///bda/processed/year_2026_series_summary")


def main() -> None:
    started = time.perf_counter()
    master = os.environ.get("SPARK_MASTER", "local[*]")
    builder = (SparkSession.builder.appName("BDA-HDFS-Integration")
               .master(master)
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.sql.adaptive.enabled", "true"))
    if master == "yarn":
        # This pseudo-cluster is a single WSL host; use the same loopback
        # address for the client driver and local NodeManager container.
        builder = builder.config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        source = spark.read.parquet(INPUT)
        required = {"date", "symbol", "series", "close", "volume"}
        missing = sorted(required - set(source.columns))
        if missing:
            raise ValueError(f"The HDFS sample lacks required fields: {missing}")
        summary = (source.withColumn("date", F.to_date("date"))
                   .groupBy("series")
                   .agg(F.count("*").alias("observations"),
                        F.countDistinct("symbol").alias("symbols"),
                        F.min("date").alias("first_date"), F.max("date").alias("last_date"),
                        F.avg("close").alias("mean_close_inr"), F.sum("volume").alias("total_volume")))
        summary.write.mode("overwrite").parquet(OUTPUT)
        result = spark.read.parquet(OUTPUT)
        series_rows = [row.asDict(recursive=True) for row in result.orderBy("series").collect()]
        report = {
            "status": "successful",
            "execution_mode": os.environ.get("SPARK_MASTER", "local[*]"),
            "storage": "HDFS single-node pseudo-distributed",
            "hadoop_version": spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
            "spark_version": spark.version,
            "input_path": INPUT,
            "output_path": OUTPUT,
            "input_rows": int(source.count()),
            "output_rows": int(result.count()),
            "summary_by_series": series_rows,
            "elapsed_seconds": round(time.perf_counter() - started, 2),
            "replication_factor": 1,
        }
        report_name = "hdfs_integration_yarn_report.json" if report["execution_mode"] == "yarn" else "hdfs_integration_report.json"
        target = ROOT / "dataset" / "processed" / report_name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
        print(json.dumps(report, indent=2, default=str))
        print(f"HDFS integration report: {target}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
