"""Common pilot and evaluation interface. Baselines: Shiva. Harness and verification: Pranay."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import numpy as np
from pyspark.sql import SparkSession, functions as F

from benchmark_data import full_oracle, load_dataset
from incremental_join import (
    EMPTY_STATS, SIDES, Layout, RangeStore, concatenate_rows,
    imbalance, initial_layout, range_work, refresh_counts, repartition_selected,
    row_tokens, run_join, select_ranges, verify, write_rows,
)


PROJECT = Path(__file__).resolve().parents[1]
AQE = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "3.0",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "131072",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "65536",
    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
}


def sql_pairs(left, right, variant, hot, salts, sizes):
    if variant == "broadcast":
        if sizes[0] < sizes[1]:
            left = F.broadcast(left)
        else:
            right = F.broadcast(right)
    keys = ["join_key"]
    if variant == "salting" and hot:
        is_hot = F.col("join_key").isin(hot)
        left = left.withColumn("salt", F.when(is_hot, F.pmod("h1", F.lit(salts))).otherwise(F.lit(0)))
        right = right.withColumn("salt", F.explode(F.when(is_hot, F.sequence(F.lit(0), F.lit(salts - 1)))
                                                  .otherwise(F.array(F.lit(0)))))
        left = left.hint("merge")
        right = right.hint("merge")
        keys.append("salt")
    return left.alias("r").join(right.alias("s"), keys).select(
        "join_key", (F.col("r.h1") * F.col("s.h1")).alias("p1"),
        (F.col("r.h2") * F.col("s.h2")).alias("p2"),
    )


def sql_join(frames, number, variant, counts, salts, arrivals, totals):
    hot = []
    if variant == "salting":
        keys, weights = counts.products()
        if len(keys):
            hot = keys[weights > weights.sum() / 32].tolist()
    left, right = frames["R"], frames["S"]
    head = sql_pairs(left.where(F.col("batch_id") == number), right.where(F.col("batch_id") <= number),
                     variant, hot, salts, (arrivals[0], totals[1]))
    if number:
        tail = sql_pairs(left.where(F.col("batch_id") < number), right.where(F.col("batch_id") == number),
                         variant, hot, salts, (totals[0] - arrivals[0], arrivals[1]))
        head = head.unionByName(tail)
    data = head.groupBy("join_key").agg(F.count("*").alias("pairs"), F.sum("p1"), F.sum("p2")).collect()
    rows = np.array([tuple(row) for row in data], dtype=np.int64).reshape(-1, 4)
    return rows[np.argsort(rows[:, 0])], []


def sample_batch(batch, rate):
    return {side: rows[row_tokens(rows[:, 1], 97 if side == "R" else 107) <= int(rate * 65_519)]
            for side, rows in batch.items()}


def replay(spark, directory, canonical, batches, oracle, domain, name, variant, trial, config, threshold):
    sc = spark.sparkContext
    range_method = variant in ("selective", "static", "full_replan", "sampled")
    counts, estimate = None, None
    accumulated = EMPTY_STATS
    store, metric_layout = None, None
    cache = sc._jvm.RangeJoinTasks.register if sc.getConf().get("spark.join.range.jvm", "false") == "true" else None
    ns = spark.newSession()
    if variant == "aqe":
        for key, value in AQE.items():
            ns.conf.set(key, value)
    frames = (None if range_method else
              {side: ns.read.parquet(str(canonical / side)) for side in SIDES})
    records = []
    totals = [0, 0]

    for number, batch in enumerate(batches):
        arrivals = [len(batch[side]) for side in SIDES]
        totals = [old + new for old, new in zip(totals, arrivals)]
        tag = f"{name}|{variant}|{threshold}|{trial}|{number}"
        rows_moved, files_rewritten, ingress_files = 0, 0, 0
        started = perf_counter()
        refresh_start = perf_counter()
        if range_method or variant == "salting" or number == 0:
            if variant == "sampled" and number:
                estimate = refresh_counts(sample_batch(batch, config["sample_rate"]), estimate)
            else:
                counts = refresh_counts(batch, counts)
            if variant == "sampled" and number == 0:
                estimate = refresh_counts(sample_batch(batch, config["sample_rate"]))
        current_counts = estimate if variant == "sampled" and number else counts
        refresh_s = perf_counter() - refresh_start
        if number == 0:
            metric_layout = initial_layout(counts, config["initial_ranges"], domain)
            if range_method:
                store = RangeStore(directory / "initial", metric_layout, cache)

        before_work = None
        selected = []
        replan_started = perf_counter()
        if range_method:
            metric_layout = store.layout
            before_work = range_work(current_counts, metric_layout.boundaries)
            if number and variant == "full_replan":
                plan = initial_layout(counts, config["initial_ranges"], domain)
                layout = Layout(metric_layout.version + 1, plan.boundaries, plan.ids)
                rows_moved = len(metric_layout.ids)
                files_rewritten = sum(len(paths) for side in SIDES for paths in store.files[side].values())
                store = RangeStore(directory / f"full_{number}", layout, cache)
                store.append({side: concatenate_rows(item[side] for item in batches[:number]) for side in SIDES},
                             f"history_{number}")
            elif number and variant in ("selective", "sampled"):
                selected = select_ranges(before_work, threshold)
                rows_moved, files_rewritten = repartition_selected(store, current_counts, selected, before_work)
            metric_layout = store.layout
        replan_s = perf_counter() - replan_started
        if range_method:
            ingress_files = store.append(batch, f"ingress_{number}")

        sc.setJobGroup(tag, tag)
        join_start = perf_counter()
        if range_method:
            new_pairs, job_ranges = run_join(spark, store, number)
        else:
            new_pairs, job_ranges = sql_join(frames, number, variant, counts, config["salts"], arrivals, totals)
        join_s = perf_counter() - join_start
        elapsed = perf_counter() - started
        sc.setLocalProperty("spark.jobGroup.id", None)

        accumulated = verify(accumulated, new_pairs, oracle[number])
        truth = oracle[number]
        true_indices = np.searchsorted(metric_layout.boundaries, truth[:, 0], side="right")
        true_work = np.zeros(len(metric_layout.ids), dtype=np.int64)
        np.add.at(true_work, true_indices, truth[:, 1])
        if before_work is None:
            before_work = true_work
        if range_method:
            estimated_work = range_work(current_counts, metric_layout.boundaries)
            if variant == "sampled" and number:
                estimated_work = np.rint(estimated_work / config["sample_rate"] ** 2).astype(np.int64)
        else:
            estimated_work = true_work
        max_index = int(true_work.argmax())
        max_truth = truth[true_indices == max_index, 1]
        share = float(max_truth.max() / true_work[max_index]) if true_work[max_index] else 0.0
        records.append({
            "group": tag, "dataset": name, "method": variant, "threshold": threshold, "trial": trial,
            "batch": number, "measured": trial >= config["warmup"] + config["discard"],
            "layout_version": metric_layout.version, "range_ids": list(metric_layout.ids), "join_task_ranges": job_ranges,
            "work_by_range": true_work.tolist(), "estimated_work_by_range": estimated_work.tolist(),
            "imbalance_before": imbalance(before_work), "imbalance_after": imbalance(true_work),
            "heaviest_range_top_key_share": share, "estimate_refresh_s": refresh_s,
            "repartition_s": replan_s, "join_s": join_s, "batch_s": elapsed,
            "selected_indices": selected, "ranges_moved": rows_moved, "files_rewritten": files_rewritten,
            "ingress_files": ingress_files, "accumulated_r": totals[0],
            "accumulated_s": totals[1], "new_pairs": int(new_pairs[:, 1].sum()),
            "cumulative_pairs": int(accumulated[:, 1].sum()), "verified": True, "application_id": sc.applicationId,
        })
    return records


def write_json(path, value):
    staging = path.with_suffix(".tmp")
    staging.write_text(json.dumps(value) + "\n", encoding="utf-8")
    staging.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("check", "pilot", "full"))
    parser.add_argument("--datasets", nargs="+")
    parser.add_argument("--methods", nargs="+")
    parser.add_argument("--trials", type=int)
    parser.add_argument("--limit-batches", type=int)
    args = parser.parse_args()
    config = json.loads((PROJECT / "experiments" / "benchmark.json").read_text(encoding="utf-8"))
    data = PROJECT / "data"
    output = PROJECT / "results" / f"{args.phase}_runs"
    output.mkdir(exist_ok=True)
    synthetic = sorted(path.name for path in (data / "zipf").iterdir() if path.is_dir())
    names = args.datasets or (synthetic + config["realism"] if args.phase == "full" else synthetic)
    choices = args.methods or config[args.phase + "_methods"]
    repeats = args.trials if args.trials is not None else config["warmup"] + config["discard"] + config["repeats"]

    spark = SparkSession.builder.appName(f"join-{args.phase}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        for name in names:
            windows = config["realism_windows"] if name in config["realism"] else 11
            batches, domain = load_dataset(data, name, windows)
            if args.limit_batches:
                batches = batches[:args.limit_batches]
            expected = list(full_oracle(batches))
            with TemporaryDirectory(prefix="join-benchmark-") as scratch:
                scratch = Path(scratch)
                canonical = scratch / "canonical"
                if set(choices) & {"defaults", "aqe", "broadcast", "salting"}:
                    for n, batch in enumerate(batches):
                        for side in SIDES:
                            write_rows(canonical / side / f"batch_{n:02}.parquet", batch[side])
                for variant in choices:
                    if args.phase == "full" and name in synthetic and variant in config["reuse_pilot"] and not args.methods:
                        continue
                    if variant == "selective":
                        thresholds = config["thresholds"] if args.phase == "pilot" else [config["selected_threshold"]]
                    else:
                        thresholds = [config["selected_threshold"] if variant == "sampled" else None]
                    for threshold in thresholds:
                        for trial in range(repeats):
                            path = output / f"{name}--{variant}--{threshold}--{trial}.json"
                            if path.exists():
                                continue
                            with TemporaryDirectory(dir=scratch) as replay_dir:
                                records = replay(spark, Path(replay_dir), canonical, batches, expected, domain,
                                                 name, variant, trial, config, threshold)
                            write_json(path, records)
                            print(f"{args.phase} {name} {variant} {threshold} trial {trial}: {len(records)} verified batches",
                                  flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
