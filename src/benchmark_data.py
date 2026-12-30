"""Normalize the fixed Phase 1 input snapshots for the common Spark harness."""

from pathlib import Path

import numpy as np
import pyarrow.dataset as ds

from incremental_join import SIDES, concatenate_rows, key_stats, make_rows, oracle_join


def column(table, name):
    return table[name].to_numpy()


def load_dataset(root, name, windows):
    root = Path(root)
    if name.startswith("zipf_"):
        source = ds.dataset(root / "zipf" / name / "parquet", format="parquet", partitioning="hive")
        rows = {}
        for side in SIDES:
            table = source.to_table(columns=["side", "row_id", "batch_id", "join_key"],
                                    filter=ds.field("side") == side)
            rows[side] = make_rows(column(table, "join_key"), column(table, "row_id"),
                                   column(table, "batch_id"), side)
        return split_batches(rows, windows), (1, 100_000)

    if name == "tpch_sf1":
        specs = [("orders", ["orderkey", "orderdate"]), ("lineitem", ["orderkey", "orderdate", "linenumber"])]
        rows = {}
        date_start = np.datetime64("1992-01-01")
        for side, (table_name, fields) in zip(SIDES, specs):
            table = ds.dataset(root / name / table_name, format="parquet").to_table(columns=fields)
            keys = column(table, "orderkey")
            ids = keys if side == "R" else keys * 8 + column(table, "linenumber")
            days = (column(table, "orderdate").astype("datetime64[D]") - date_start).astype(np.int64)
            rows[side] = make_rows(keys, ids, days * windows // 2406, side)
        return split_batches(rows, windows), None

    if name == "uci_clickstream":
        rows = {}
        epoch = np.datetime64("2008-04-01")
        for side, table_name in zip(SIDES, ("clicks", "daily_products")):
            source = ds.dataset(root / name / table_name, format="parquet", partitioning="hive")
            fields = ["day", "product_code"] + (["session_id", "click_order"] if side == "R" else [])
            table = source.to_table(columns=fields)
            days = (column(table, "day").astype("datetime64[D]") - epoch).astype(np.int64)
            # Three ASCII bytes suffice for each source product code.
            codes = np.array([int.from_bytes(value.encode("ascii"), "big") for value in column(table, "product_code")])
            if codes.max() >= 1 << 24:
                raise ValueError("Product code exceeded three ASCII bytes")
            combined = (days << 24) + codes
            ids = ((column(table, "session_id").astype(np.int64) << 32) + column(table, "click_order")
                   if side == "R" else combined)
            rows[side] = (combined, ids, days * windows // 135)
        dictionary = np.unique(np.concatenate([rows[side][0] for side in SIDES]))
        normalized = {side: make_rows(np.searchsorted(dictionary, keys), ids, batch, side)
                      for side, (keys, ids, batch) in rows.items()}
        return split_batches(normalized, windows), None

    raise ValueError(f"Unknown dataset {name}")


def split_batches(rows, windows):
    tables = {}
    for side, block in rows.items():
        ordered = block[np.argsort(block[:, 2], kind="stable")]
        tables[side] = np.split(ordered, np.searchsorted(ordered[:, 2], range(1, windows)))
    return [dict(zip(SIDES, pair)) for pair in zip(*(tables[side] for side in SIDES))]


def full_oracle(batches):
    for index in range(len(batches)):
        left, right = [key_stats(concatenate_rows(batch[side] for batch in batches[:index + 1])) for side in SIDES]
        yield oracle_join(left, right)
