"""Run the Phase 0 smoke join. Owner: Pranay."""

import json
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession


def main():
    spark = SparkSession.builder.appName("phase0-smoke-join").getOrCreate()
    try:
        context = spark.sparkContext
        jvm = context._jvm

        started = perf_counter()
        matches = spark.sql(
            """
            SELECT r.join_key, r.row_id AS row_id_r, s.row_id AS row_id_s
            FROM VALUES (1, 10), (1, 11), (2, 12) AS r(join_key, row_id)
            JOIN VALUES (1, 20), (3, 21) AS s(join_key, row_id)
              ON r.join_key = s.join_key
            """
        ).collect()
        join_seconds = perf_counter() - started

        actual = sorted(tuple(row) for row in matches)
        expected = [(1, 10, 20), (1, 11, 20)]
        if actual != expected:
            raise RuntimeError(f"Expected {expected}, got {actual}")

        result = {
            "master": context.master,
            "driver_memory": context.getConf().get("spark.driver.memory"),
            "spark_version": spark.version,
            "hadoop_version": jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
            "java_version": jvm.java.lang.System.getProperty("java.version"),
            "matches": actual,
            "join_seconds": join_seconds,
        }
    finally:
        spark.stop()

    output = Path(__file__).resolve().parents[1] / "results" / "phase0_smoke_join.json"
    report = json.dumps(result, indent=2)
    output.write_text(report + "\n", encoding="utf-8")
    print(report)


if __name__ == "__main__":
    main()
