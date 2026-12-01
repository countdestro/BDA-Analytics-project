"""Save a formatted Spark physical plan for a partition-pruned summary query."""
from __future__ import annotations

import os
import sys
import time
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[2]
INPUT = ROOT / "dataset" / "processed" / "spark_output" / "prices_clean"
OUTPUT = ROOT / "dataset" / "processed" / "spark_output" / "prices_execution_plan.txt"


def main() -> None:
    if not INPUT.exists():
        raise FileNotFoundError(f"Cleaned price data is missing: {INPUT}. Run the ETL first.")
    spark = (SparkSession.builder.appName("NSE-Physical-Plan")
             .master("local[*]")
             .config("spark.driver.memory", "6g")
             .config("spark.sql.shuffle.partitions", "12")
             .config("spark.sql.adaptive.enabled", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    started = time.perf_counter()
    try:
        prices = spark.read.parquet(INPUT.as_posix())
        query = (prices.filter(F.col("year") >= 2026)
                 .groupBy("series")
                 .agg(F.count("*").alias("observations"),
                      F.countDistinct("symbol").alias("symbols"),
                      F.sum("volume").alias("total_volume")))
        captured = StringIO()
        with redirect_stdout(captured):
            query.explain(mode="formatted")
        plan = captured.getvalue().strip()
        if not plan:
            plan = query._jdf.queryExecution().executedPlan().toString()
        OUTPUT.write_text(plan + "\n", encoding="utf-8")
        print(f"Saved Spark physical plan: {OUTPUT}")
        print(f"Plan generation time: {time.perf_counter() - started:.2f}s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
