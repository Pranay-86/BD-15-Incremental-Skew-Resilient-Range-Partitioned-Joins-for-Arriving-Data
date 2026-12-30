"""Measure the selectivity of a single Parquet range rewrite. Owner: Pranay."""

import hashlib
import json
import platform
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from urllib.request import urlopen

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT = Path(__file__).resolve().parents[1]
BOUNDARIES = list(range(2, 64, 2))
FLAGGED_RANGE_ID = BOUNDARIES.index(30) + 1


def input_rows(spark, side):
    unmatched_key = -2 if side == "R" else 65
    return spark.range(70).selectExpr(
        "id AS row_id",
        f"""CASE WHEN id < 64 THEN id WHEN id < 67 THEN 30
                 WHEN id = 67 THEN -1 WHEN id = 68 THEN 64
                 ELSE {unmatched_key} END AS join_key""",
    )


def assign_ranges(rows, boundaries):
    range_id = F.lit(len(boundaries))
    for index, upper_bound in reversed(list(enumerate(boundaries))):
        range_id = F.when(F.col("join_key") < upper_bound, index).otherwise(range_id)
    return rows.withColumn("range_id", range_id)


def file_manifest(layout):
    return {
        path.relative_to(layout).as_posix(): {
            "size_bytes": path.stat().st_size,
            "modified_ns": path.stat().st_mtime_ns,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }
        for side in ("R", "S")
        for path in sorted((layout / side).rglob("*"))
        if path.is_file()
    }


def stage_metrics(context):
    context._jsc.sc().listenerBus().waitUntilEmpty(10_000)
    port = urlsplit(context.uiWebUrl).port
    url = f"http://127.0.0.1:{port}/api/v1/applications/{context.applicationId}/stages?status=complete"
    with urlopen(url, timeout=10) as response:
        stages = json.load(response)
    return {(stage["stageId"], stage["attemptId"]): stage for stage in stages}


def shuffle_between(before, after):
    new_stages = [after[key] for key in sorted(after.keys() - before.keys())]
    if not new_stages:
        raise RuntimeError("Spark reported no completed stages for the measured action")
    return {
        "stage_ids": [stage["stageId"] for stage in new_stages],
        "read_bytes": sum(stage["shuffleReadBytes"] for stage in new_stages),
        "write_bytes": sum(stage["shuffleWriteBytes"] for stage in new_stages),
    }


def matched_pairs(left, right):
    joined = left.withColumnRenamed("row_id", "row_id_r").join(
        right.withColumnRenamed("row_id", "row_id_s"), "join_key"
    )
    return [tuple(row) for row in joined.select("join_key", "row_id_r", "row_id_s").collect()]


def run_spike(spark, directory):
    layout = directory / "layout"
    layout.mkdir()
    layout_map = {"version": 1, "boundaries": BOUNDARIES}
    map_v1 = layout / "layout_v1.json"
    map_v1.write_text(json.dumps(layout_map, indent=2), encoding="utf-8")
    boundaries = json.loads(map_v1.read_text(encoding="utf-8"))["boundaries"]
    inputs = {side: input_rows(spark, side) for side in ("R", "S")}
    for side, rows in inputs.items():
        assigned = assign_ranges(rows, boundaries)
        assigned.coalesce(1).write.partitionBy("range_id").parquet((layout / side).as_posix())

    before_files = file_manifest(layout)
    before_rewrite = stage_metrics(spark.sparkContext)
    replacements = directory / "replacements"
    old_ranges = directory / "old_ranges"
    old_ranges.mkdir()
    for side in inputs:
        name = f"range_id={FLAGGED_RANGE_ID}"
        original = layout / side / name
        replacement = replacements / side / name
        spark.read.parquet(original.as_posix()).coalesce(1).write.parquet(replacement.as_posix())
        original.rename(old_ranges / side)
        replacement.rename(original)

    layout_map["version"] = 2
    map_v2 = layout / "layout_v2.json"
    map_v2.write_text(json.dumps(layout_map, indent=2), encoding="utf-8")
    after_rewrite = stage_metrics(spark.sparkContext)
    after_files = file_manifest(layout)
    changed_files = sorted(
        name for name in before_files.keys() | after_files.keys()
        if before_files.get(name) != after_files.get(name)
    )
    changed_ranges = sorted({str(Path(name).parent.as_posix()) for name in changed_files})
    expected_ranges = sorted(f"{side}/range_id={FLAGGED_RANGE_ID}" for side in inputs)

    pairs = []
    current_map = json.loads(map_v2.read_text(encoding="utf-8"))
    for range_id in range(len(current_map["boundaries"]) + 1):
        name = f"range_id={range_id}"
        rows = [spark.read.parquet((layout / side / name).as_posix()) for side in inputs]
        pairs.extend(matched_pairs(*rows))
    after_join = stage_metrics(spark.sparkContext)
    expected = matched_pairs(inputs["R"], inputs["S"])

    context = spark.sparkContext
    jvm = context._jvm
    return {
        "runtime": {
            "os": platform.platform(),
            "python_version": platform.python_version(),
            "java_version": jvm.java.lang.System.getProperty("java.version"),
            "spark_version": spark.version,
            "hadoop_version": jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
            "master": context.master,
            "driver_memory": context.getConf().get("spark.driver.memory"),
        },
        "layout_versions": [1, current_map["version"]],
        "boundaries": current_map["boundaries"],
        "flagged_range_id": FLAGGED_RANGE_ID,
        "changed_range_directories": changed_ranges,
        "only_flagged_range_changed": changed_ranges == expected_ranges,
        "files_before": before_files,
        "files_after": after_files,
        "changed_files": changed_files,
        "rewrite_shuffle": shuffle_between(before_rewrite, after_rewrite),
        "per_range_join_shuffle": shuffle_between(after_rewrite, after_join),
        "per_range_join_matches": sorted(pairs),
        "full_join_matches": sorted(expected),
        "join_correct": sorted(pairs) == sorted(expected),
    }


def main():
    spark = SparkSession.builder.appName("phase0-selectivity-spike").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        with TemporaryDirectory(prefix="phase0-selectivity-", dir=PROJECT / "data") as work:
            result = run_spike(spark, Path(work))
    finally:
        spark.stop()

    output = PROJECT / "results" / "phase0_selectivity_spike.json"
    output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(output)


if __name__ == "__main__":
    main()
