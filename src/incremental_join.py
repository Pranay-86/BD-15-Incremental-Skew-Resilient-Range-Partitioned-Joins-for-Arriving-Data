"""Exact incremental counts, range placement, and pair verification. Owner: Pranay."""

from dataclasses import asdict, dataclass
from collections import Counter
import json
from pathlib import Path
from struct import pack

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


SIDES = ("R", "S")
FIELDS = ("join_key", "row_id", "batch_id", "h1", "h2")
EMPTY_ROWS = np.empty((0, len(FIELDS)), dtype=np.int64)
EMPTY_STATS = np.empty((0, 4), dtype=np.int64)


def row_tokens(ids, salt):
    value = np.asarray(ids, dtype=np.uint64) + np.uint64(salt)
    value = (value ^ (value >> 30)) * np.uint64(0xBF58476D1CE4E5B9)
    value = (value ^ (value >> 27)) * np.uint64(0x94D049BB133111EB)
    value ^= value >> 31
    return (value % 65_519 + 1).astype(np.int64)


def make_rows(keys, ids, batches, side):
    salts = (1, 11) if side == "R" else (101, 111)
    return np.column_stack((keys, ids, batches, *(row_tokens(ids, salt) for salt in salts)))


def concatenate_rows(blocks):
    blocks = [block for block in blocks if len(block)]
    return np.concatenate(blocks) if blocks else EMPTY_ROWS


def write_rows(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table({name: pa.array(rows[:, column]) for column, name in enumerate(FIELDS)})
    pq.write_table(table, path, compression="snappy")


def read_rows(paths):
    def read(path):
        table = pq.ParquetFile(path).read(use_threads=False)
        return np.column_stack([table[column].to_numpy() for column in FIELDS])

    return concatenate_rows(read(path) for path in paths)


class Frequencies:
    def __init__(self):
        self.origin = 0
        self.limit = 0
        self.values = np.zeros((2, 0), dtype=np.int64)
        self.sparse = None

    def products(self):
        if self.sparse is not None:
            left, right = self.sparse
            keys = sorted(left.keys() & right.keys())
            return np.asarray(keys, dtype=np.int64), np.asarray([left[k] * right[k] for k in keys], dtype=np.int64)
        work = self.values[0] * self.values[1]
        nonzero = np.flatnonzero(work)
        return nonzero + self.origin, work[nonzero]


def refresh_counts(batch, counts=None):
    counts = Frequencies() if counts is None else counts
    keys = [batch[side][:, 0] for side in SIDES]
    populated = [values for values in keys if len(values)]
    if not populated:
        return counts
    lo = int(min(values.min() for values in populated))
    hi = int(max(values.max() for values in populated)) + 1
    if counts.limit > counts.origin:
        lo = min(lo, counts.origin)
        hi = max(hi, counts.limit)
    if counts.sparse is not None or hi - lo > 10_000_000:
        if counts.sparse is None:
            counts.sparse = [Counter({int(i) + counts.origin: int(side[i]) for i in np.flatnonzero(side)})
                             for side in counts.values]
            counts.values = None
        for counter, data in zip(counts.sparse, keys):
            counter.update(map(int, data))
        counts.origin, counts.limit = lo, hi
        return counts
    if lo != counts.origin or hi - lo != counts.values.shape[1]:
        resized = np.zeros((2, hi - lo), dtype=np.int64)
        if counts.values.size:
            start = counts.origin - lo
            resized[:, start:start + counts.values.shape[1]] = counts.values
        counts.values, counts.origin = resized, lo
    counts.limit = hi
    for side, values in enumerate(keys):
        np.add.at(counts.values[side], values - counts.origin, 1)
    return counts


@dataclass(frozen=True)
class Layout:
    version: int
    boundaries: tuple
    ids: tuple


def initial_layout(counts, number, domain=None):
    keys, weights = counts.products()
    if domain is None:
        domain = (counts.origin, counts.limit - 1)
    low, high = domain
    number = min(number, high - low + 1)
    if number < 1:
        return Layout(1, (), (0,))
    total = int(weights.sum())
    prefix = np.cumsum(weights)
    boundaries, previous = [], low
    for i in range(1, number):
        target = (total * i + number - 1) // number
        cut = int(keys[np.searchsorted(prefix, target)]) + 1 if total else low + (high - low + 1) * i // number
        previous = min(max(cut, previous + 1), high - (number - i) + 1)
        boundaries.append(previous)
    return Layout(1, tuple(boundaries), tuple(range(number)))


def assign_to_range(batch, layout_map):
    return np.asarray(layout_map.ids)[np.searchsorted(layout_map.boundaries, batch[:, 0], side="right")]


def range_work(counts, boundaries):
    keys, weights = counts.products()
    offsets = np.searchsorted(keys, boundaries)
    prefix = np.r_[np.int64(0), np.cumsum(weights)]
    return np.diff(prefix[np.r_[0, offsets, len(keys)]])


def imbalance(work):
    return float(work.max() / work.mean()) if work.sum() else 0.0


def select_ranges(work, threshold):
    return np.flatnonzero(work > threshold * work.mean()).tolist()


def heaviest_key_share(counts, boundaries, work):
    if not work.sum():
        return 0.0
    index = int(work.argmax())
    keys, weights = counts.products()
    start = np.searchsorted(keys, boundaries[index - 1]) if index else 0
    stop = np.searchsorted(keys, boundaries[index]) if index < len(boundaries) else len(keys)
    return float(weights[start:stop].max() / work[index])


class RangeStore:
    def __init__(self, path, layout, cache=None):
        self.path = Path(path)
        self.path.mkdir()
        self.files = {side: {} for side in SIDES}
        self.cache = cache
        self.layout = None
        self.set_layout(layout)

    def set_layout(self, layout):
        version = self.path / f"layout_v{layout.version}.json"
        version.write_text(json.dumps(asdict(layout)) + "\n", encoding="utf-8")
        pending = self.path / "current.tmp"
        pending.write_text(version.name + "\n", encoding="utf-8")
        pending.replace(self.path / "current")
        self.layout = layout

    def append(self, batch, suffix, layout=None):
        layout = self.layout if layout is None else layout
        written = 0
        payload = bytearray()
        for side, rows in batch.items():
            if not len(rows):
                continue
            assigned = assign_to_range(rows, layout)
            order = np.argsort(assigned, kind="stable")
            ids, offsets = np.unique(assigned[order], return_index=True)
            for range_id, group in zip(ids, np.split(order, offsets[1:])):
                path = self.path / side / f"range_id={range_id}" / f"{suffix}.parquet"
                data = rows[group]
                write_rows(path, data)
                if self.cache is not None:
                    name = str(path).encode("utf-8")
                    columns = np.ascontiguousarray(data[:, (0, 2, 3, 4)], dtype="<i8")
                    if payload and len(payload) + columns.nbytes > 4 * 1024 * 1024:
                        self.cache(payload)
                        payload.clear()
                    if columns.nbytes <= 4 * 1024 * 1024:
                        payload.extend(pack("<I", len(name)))
                        payload.extend(name)
                        payload.extend(pack("<I", columns.size))
                        payload.extend(columns.tobytes())
                self.files[side].setdefault(int(range_id), []).append(path)
                written += 1
        if payload:
            self.cache(payload)
        return written


def repartition_selected(store, counts, selected, work):
    old = store.layout
    boundaries, ids, replaced = [], [], []
    new_id = max(old.ids) + 1
    keys, weights = counts.products()
    for index, parent in enumerate(old.ids):
        low = old.boundaries[index - 1] if index else None
        high = old.boundaries[index] if index < len(old.boundaries) else None
        cuts = ()
        if index in selected:
            start = 0 if low is None else np.searchsorted(keys, low)
            stop = len(keys) if high is None else np.searchsorted(keys, high)
            parts = min(8, int(np.ceil(work[index] / work.mean())), stop - start)
            if parts > 1:
                prefix = np.cumsum(weights[start:stop])
                targets = (prefix[-1] * np.arange(1, parts) + parts - 1) // parts
                positions = np.unique(np.searchsorted(prefix, targets) + 1)
                cuts = tuple(int(k) for k in keys[start + positions[positions < stop - start]])
        if cuts:
            replaced.append(parent)
            boundaries.extend(cuts)
            ids.extend(range(new_id, new_id + len(cuts) + 1))
            new_id += len(cuts) + 1
        else:
            ids.append(parent)
        if high is not None:
            boundaries.append(high)

    if not replaced:
        return 0, 0
    layout = Layout(old.version + 1, tuple(boundaries), tuple(ids))
    parents = {side: [path for range_id in replaced for path in store.files[side].get(range_id, [])]
               for side in SIDES}
    store.append({side: read_rows(paths) for side, paths in parents.items()}, f"rewrite_{layout.version}", layout)
    store.set_layout(layout)
    for side in SIDES:
        for range_id in replaced:
            store.files[side].pop(range_id, None)
    return len(replaced), sum(map(len, parents.values()))


def merge_stats(parts):
    parts = [part for part in parts if len(part)]
    if not parts:
        return EMPTY_STATS
    combined = np.concatenate(parts)
    combined = combined[np.argsort(combined[:, 0], kind="stable")]
    starts = np.r_[0, np.flatnonzero(np.diff(combined[:, 0])) + 1]
    return np.column_stack((combined[starts, 0], np.add.reduceat(combined[:, 1:], starts, axis=0)))


def key_stats(rows):
    if not len(rows):
        return EMPTY_STATS
    ordered = rows[np.argsort(rows[:, 0], kind="stable")]
    keys, start, counts = np.unique(ordered[:, 0], return_index=True, return_counts=True)
    return np.column_stack((keys, counts, np.add.reduceat(ordered[:, 3:], start, axis=0)))


def oracle_join(left, right):
    keys, ir, js = np.intersect1d(left[:, 0], right[:, 0], assume_unique=True, return_indices=True)
    return np.column_stack((keys, left[ir, 1:] * right[js, 1:]))


def pair_stats(left, right):
    if not len(left) or not len(right):
        return EMPTY_STATS
    ordered = [rows[np.argsort(rows[:, 0], kind="stable")] for rows in (left, right)]
    ri, si = [np.unique(rows[:, 0], return_index=True, return_counts=True) for rows in ordered]
    keys, a, b = np.intersect1d(ri[0], si[0], assume_unique=True, return_indices=True)
    if not len(keys):
        return EMPTY_STATS
    counts = ri[2][a] * si[2][b]
    end = np.cumsum(counts)
    start = end - counts
    checks = np.zeros((len(keys), 2), dtype=np.int64)
    for begin in range(0, int(end[-1]), 262_144):
        pairs = np.arange(begin, min(begin + 262_144, int(end[-1])), dtype=np.int64)
        groups = np.searchsorted(end, pairs, side="right")
        within = pairs - start[groups]
        right_count = si[2][b[groups]]
        lrow = ri[1][a[groups]] + within // right_count
        rrow = si[1][b[groups]] + within % right_count
        tokens = ordered[0][lrow, 3:] * ordered[1][rrow, 3:]
        starts = np.r_[0, np.flatnonzero(np.diff(groups)) + 1]
        checks[groups[starts]] += np.add.reduceat(tokens, starts, axis=0)
    return np.column_stack((keys, counts, checks))


def join_range(task):
    left_files, right_files, batch_id = task
    left, right = read_rows(left_files), read_rows(right_files)
    new_r, new_s = left[:, 2] == batch_id, right[:, 2] == batch_id
    return merge_stats((pair_stats(left[new_r], right), pair_stats(left[~new_r], right[new_s])))


def run_join(spark, store, batch_id):
    ids = [i for i in store.layout.ids if i in store.files["R"] and i in store.files["S"]]
    tasks = [[list(store.files[side][i]) for side in SIDES] + [batch_id] for i in ids]
    if not tasks:
        return EMPTY_STATS, []
    context = spark.sparkContext
    if context.getConf().get("spark.join.range.jvm", "false") == "true":
        job = json.dumps([[list(map(str, paths)) for paths in task[:2]] for task in tasks])
        packed = context._jvm.RangeJoinTasks.run(context._jsc, job, batch_id)
        rows = np.frombuffer(packed, dtype="<i8").reshape(-1, 4)
        return rows[np.argsort(rows[:, 0])], ids
    partial = spark.sparkContext.parallelize(tasks, len(tasks)).map(join_range).collect()
    return merge_stats(partial), ids


def verify(previous, new_pairs, full_recomputation):
    accumulated = merge_stats((previous, new_pairs))
    if not np.array_equal(accumulated, full_recomputation):
        raise AssertionError("Full recomputation disagrees with the per-key counts or pair checksums")
    return accumulated
