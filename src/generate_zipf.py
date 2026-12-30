"""Generate the Phase 1 synthetic Zipf datasets. Owner: Shiva."""

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter
from hashlib import sha256
from itertools import accumulate, chain
import json
import platform
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory


PROJECT = Path(__file__).resolve().parents[1]
INPUTS = ("R", "S")


def seed_for(exponent, side, purpose):
    tag = f"phase-1-zipf|{exponent}|{side}|{purpose}"
    return int.from_bytes(sha256(tag.encode("ascii")).digest()[:8], "big")


def zipf_batches(config, level, seed):
    population = range(1, config["key_domain_size"] + 1)
    weights = list(accumulate(rank ** -level["exponent"] for rank in population))
    rng = Random(seed)
    initial = rng.choices(population, cum_weights=weights, k=level["initial_rows_per_input"])
    batches = [rng.choices(population, cum_weights=weights, k=level["batch_rows_per_input"])
               for _ in range(config["batches"])]
    return [initial, *batches]


def initial_range_boundaries(left, right, domain_size, ranges):
    """Find equal-work quantile cuts and advance ties to distinct legal cuts."""
    left_counts = Counter(left)
    right_counts = Counter(right)
    prefix = list(accumulate(left_counts[k] * right_counts[k] for k in range(1, domain_size + 1)))
    if not prefix[-1]:
        raise ValueError("The initial Zipf inputs have no matching keys")

    boundaries = []
    previous = 1
    for i in range(1, ranges):
        target = (prefix[-1] * i + ranges - 1) // ranges
        quantile_cut = bisect_left(prefix, target) + 2
        upper_limit = domain_size - (ranges - i) + 1
        previous = min(max(quantile_cut, previous + 1), upper_limit)
        boundaries.append(previous)
    return boundaries


def drift_keys(config, boundaries, mode):
    tail = config["tail_rank"]
    if mode == "new_hot_key":
        return [tail]

    edges = [1, *boundaries, config["key_domain_size"] + 1]
    if mode == "several_keys_one_range":
        index = bisect_right(boundaries, tail)
        start, stop = edges[index:index + 2]
        if stop - start < 5:
            raise ValueError(f"The range containing rank {tail} has fewer than five keys")
        first = min(max(tail - 2, start), stop - 5)
        return list(range(first, first + 5))

    if mode == "drift_across_ranges":
        return [(start + stop - 1) // 2 for start, stop in zip(edges, edges[1:])]
    raise ValueError(f"Unknown drift mode {mode}")


def apply_drift(batches, first_drift, seed, keys, redirected):
    quotient, remainder = divmod(redirected, len(keys))
    allocations = [quotient + (i < remainder) for i in range(len(keys))]
    replacements = list(chain.from_iterable([k] * n for k, n in zip(keys, allocations)))
    rng = Random(seed)
    output = list(batches[:first_drift])
    for base in batches[first_drift:]:
        batch = base.copy()
        for index, key in zip(rng.sample(range(len(batch)), redirected), replacements):
            batch[index] = key
        output.append(batch)
    return output, allocations


def count_pairs_by_batch(tables):
    counts_r, counts_s = Counter(), Counter()
    result = []
    for batch_r, batch_s in zip(tables["R"], tables["S"]):
        counts_r.update(batch_r)
        counts_s.update(batch_s)
        result.append(sum(count_r * counts_s[k] for k, count_r in counts_r.items()))
    return result


def datasets(config, saved_seeds=None):
    for level in config["zipf_levels"]:
        exponent = level["exponent"]
        seeds = saved_seeds or {side: {purpose: seed_for(exponent, side, purpose)
                                       for purpose in ("zipf", "drift_positions")} for side in INPUTS}
        base = {side: zipf_batches(config, level, seeds[side]["zipf"]) for side in INPUTS}
        boundaries = initial_range_boundaries(base["R"][0], base["S"][0],
                                             config["key_domain_size"], config["ranges"])
        for mode in config["drift_modes"]:
            keys = drift_keys(config, boundaries, mode)
            redirected, remainder = divmod(level["batch_rows_per_input"] * config["redirect_percent"], 100)
            if remainder:
                raise ValueError("The redirect percentage must give an integer row count per batch")
            tables = {}
            for side, batches in base.items():
                tables[side], allocations = apply_drift(batches, config["first_drift_batch"],
                                                        seeds[side]["drift_positions"], keys, redirected)
            name = f"zipf_{exponent}_{mode}"
            run_config = dict(config, zipf_levels=[level], drift_modes=[mode])
            record = {
                "dataset": name,
                "owner": "Shiva",
                "config": run_config,
                "python_version": platform.python_version(),
                "seeds": seeds,
                "initial_range_boundaries": boundaries,
                "redirected_rows_per_input_per_drift_batch": dict(zip(keys, allocations)),
                "exact_cumulative_join_pairs_by_batch": count_pairs_by_batch(tables),
            }
            yield record, tables


def parquet_rows(tables):
    for side_number, side in enumerate(INPUTS):
        offset = 0
        for batch_id, keys in enumerate(tables[side]):
            for index, key in enumerate(keys, offset):
                yield (index * 2 + side_number, key, side, batch_id)
            offset += len(keys)


def write_dataset(spark, output, record, tables):
    target = output / record["dataset"]
    if target.exists():
        raise FileExistsError(f"{target} exists. Use --output to regenerate in a separate directory.")
    output.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".writing-", dir=output) as temporary:
        stage = Path(temporary) / "dataset"
        stage.mkdir()
        rows = spark.createDataFrame(parquet_rows(tables), "row_id long, join_key int, side string, batch_id int")
        rows.write.partitionBy("side", "batch_id").parquet((stage / "parquet").as_posix())
        (stage / "parameters.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
        stage.rename(target)


def main():
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=PROJECT / "experiments" / "zipf_synthetic.json",
                        help="Experiment configuration or a dataset's parameters.json")
    parser.add_argument("--output", type=Path, default=PROJECT / "data" / "zipf")
    arguments = parser.parse_args()
    payload = json.loads(arguments.config.read_text(encoding="utf-8"))
    config = payload.get("config", payload)
    if (config["key_domain_overlap_percent"], config["additional_duplicate_rate_percent"],
            config["null_rate_percent"]) != (100, 0, 0):
        raise ValueError("This generator requires 100% domain overlap and zero additional duplicates and nulls")
    spark = SparkSession.builder.appName("phase1-zipf").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        for record, tables in datasets(config, saved_seeds=payload.get("seeds")):
            pairs = record["exact_cumulative_join_pairs_by_batch"][-1]
            name, cap = record["dataset"], config["pair_cap"]
            if pairs > cap:
                raise SystemExit(f"STOP: {name} has {pairs:,} exact pairs, exceeding {cap:,}; no Parquet written for it.")
            print(f"Checked {name}: {pairs:,} exact pairs before write", flush=True)
            write_dataset(spark, arguments.output.resolve(), record, tables)
            print(f"Saved {name}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
