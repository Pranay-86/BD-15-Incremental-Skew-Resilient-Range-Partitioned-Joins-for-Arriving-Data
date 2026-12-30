"""Exercise exact verification, selective replacement, and the no-op path. Owner: Pranay."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
from pyspark.sql import SparkSession

from incremental_join import (
    EMPTY_STATS, Layout, RangeStore, assign_to_range, concatenate_rows, key_stats, make_rows,
    oracle_join, range_work, refresh_counts, repartition_selected, run_join, select_ranges, verify,
)


def rows(keys, start, batch, side):
    ids = np.arange(start, start + len(keys))
    return make_rows(np.array(keys), ids, np.full(len(keys), batch), side)


def manifest(store):
    return {str(file): (file.stat().st_mtime_ns, file.read_bytes())
            for side in store.files.values() for files in side.values() for file in files}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("phase2-range-verification").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        initial = {side: rows([1, 2, 3, 5, 12], 0, 0, side) for side in ("R", "S")}
        arriving = {side: rows([-1, 1, 1, 1, 2, 2, 3, 200], 5, 1, side) for side in ("R", "S")}
        layout = Layout(1, (5, 10), (0, 1, 2))
        assignments = assign_to_range(arriving["R"], layout)
        assert assignments[[0, -1]].tolist() == [0, 2]
        with TemporaryDirectory(prefix="phase2-fixture-") as directory:
            store = RangeStore(Path(directory) / "layout", layout)
            store.append(initial, "initial")
            base_count = refresh_counts(initial)
            work = range_work(base_count, layout.boundaries)
            before = manifest(store)
            assert select_ranges(work, 9) == []
            assert repartition_selected(store, base_count, [], work) == (0, 0)
            assert manifest(store) == before and store.layout.version == 1
            base, _ = run_join(spark, store, 0)
            cumulative = verify(EMPTY_STATS, base, oracle_join(key_stats(initial["R"]), key_stats(initial["S"])))
            refresh_counts(arriving, base_count)
            work = range_work(base_count, layout.boundaries)
            selected = select_ranges(work, 1.5)
            assert selected == [0]
            moved, rewritten = repartition_selected(store, base_count, selected, work)
            assert (moved, rewritten, store.layout.version) == (1, 2, 2)
            unaffected = {name: value for name, value in before.items() if "/range_id=0/" not in name}
            assert all(manifest(store)[name] == value for name, value in unaffected.items())
            store.append(arriving, "arrival")
            delta, _ = run_join(spark, store, 1)
            all_stats = [key_stats(concatenate_rows((initial[side], arriving[side]))) for side in ("R", "S")]
            actual = verify(cumulative, delta, oracle_join(*all_stats))
            result = {"no_op_verified": True, "no_op_rewritten_files": 0, "open_ends_verified": True,
                      "ranges_replaced": moved, "files_rewritten": rewritten, "unaffected_files": len(unaffected),
                      "cumulative_pairs": int(actual[:, 1].sum()), "pair_counts_and_checksums_verified": True}
            args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
            print(json.dumps(result), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
