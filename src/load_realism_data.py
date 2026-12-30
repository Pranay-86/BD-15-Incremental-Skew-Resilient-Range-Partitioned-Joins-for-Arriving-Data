"""Prepare the Phase 1 realism inputs as Parquet. Owner: Shiva."""

import argparse
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F


PROJECT = Path(__file__).resolve().parents[1]
DBGEN_COMMIT = "6985da461c641fd0d255b214f2d693f1bf08bc33"
ORDERS_SCHEMA = """
    orderkey BIGINT, custkey BIGINT, orderstatus STRING, totalprice DECIMAL(15,2),
    orderdate DATE, orderpriority STRING, clerk STRING, shippriority INT,
    comment STRING, _trailing STRING
"""
LINEITEM_SCHEMA = """
    orderkey BIGINT, partkey BIGINT, suppkey BIGINT, linenumber INT,
    quantity DECIMAL(15,2), extendedprice DECIMAL(15,2), discount DECIMAL(15,2),
    tax DECIMAL(15,2), returnflag STRING, linestatus STRING, shipdate DATE,
    commitdate DATE, receiptdate DATE, shipinstruct STRING, shipmode STRING,
    comment STRING, _trailing STRING
"""
UCI_CLICKSTREAM_SCHEMA = """
    year INT, month INT, day INT, `order` INT, country INT, `session ID` INT,
    `page 1 (main category)` INT, `page 2 (clothing model)` STRING, colour INT,
    location INT, `model photography` INT, price INT, `price 2` INT, page INT
"""
UCI_CLICKSTREAM_ARCHIVE = "https://archive.ics.uci.edu/static/public/553/clickstream+data+for+online+shopping.zip"


def read_tbl(spark, path, schema):
    return (spark.read.schema(schema)
            .options(sep="|", quote="\x00", mode="FAILFAST", dateFormat="yyyy-MM-dd")
            .csv(path.as_posix()).drop("_trailing"))


def write_by_order_date(frame, path):
    dated = frame.withColumn("batch_month", F.date_format("orderdate", "yyyy-MM"))
    dated.repartition("batch_month").write.partitionBy("batch_month").parquet(path.as_posix())


def prepare_tpch(spark, source, stage):
    orders_path = (stage / "orders").as_posix()
    lineitem_path = (stage / "lineitem").as_posix()
    orders = read_tbl(spark, source / "orders.tbl", ORDERS_SCHEMA)
    write_by_order_date(orders, stage / "orders")
    saved_orders = spark.read.parquet(orders_path).select("orderkey", "orderdate")
    order_stats = saved_orders.agg(
        F.count("*").alias("rows"), F.countDistinct("orderkey").alias("unique_keys"),
        F.count("orderdate").alias("dated_rows"), F.countDistinct("orderdate").alias("dates"),
        F.min("orderdate").alias("first_day"), F.max("orderdate").alias("last_day"),
    ).first()
    if (order_stats.rows, order_stats.unique_keys, order_stats.dated_rows) != (1_500_000,) * 3:
        raise ValueError(f"Unexpected SF 1 orders readback {order_stats}")

    lineitems = read_tbl(spark, source / "lineitem.tbl", LINEITEM_SCHEMA)
    write_by_order_date(lineitems.join(saved_orders, "orderkey", "left"), stage / "lineitem")
    saved_lines = spark.read.parquet(lineitem_path).select("orderkey", "orderdate")
    order_dates = saved_orders.select("orderkey", F.col("orderdate").alias("parent_orderdate"))
    match_stats = saved_lines.join(order_dates, "orderkey", "left").agg(
        F.count("*").alias("rows"), F.count("parent_orderdate").alias("matches"),
        F.sum(F.when(F.col("orderdate") == F.col("parent_orderdate"), 1).otherwise(0)).alias("same_day"),
        F.countDistinct("orderdate").alias("dates"),
    ).first()
    if (match_stats.rows, match_stats.matches, match_stats.same_day) != (6_001_215,) * 3:
        raise ValueError(f"Unexpected SF 1 lineitem or join readback {match_stats}")
    if order_stats.dates != match_stats.dates:
        raise ValueError("Orders and Lineitem have different order-date batches")

    return {
        "dataset": "tpch_sf1", "owner": "Shiva", "scale_factor": 1,
        "source": "https://github.com/databricks/tpch-dbgen",
        "dbgen_commit": DBGEN_COMMIT, "dbgen_version": "2.17.2", "dbgen_args": ["-s", "1", "-T", "o"],
        "join_key": "orderkey", "batch_column": "orderdate", "physical_partition": "batch_month",
        "orders_rows": order_stats.rows, "lineitem_rows": match_stats.rows,
        "exact_join_pairs": match_stats.matches, "same_order_date_pairs": match_stats.same_day,
        "daily_batches": order_stats.dates, "first_batch": str(order_stats.first_day),
        "last_batch": str(order_stats.last_day),
    }


def prepare_avazu(spark, source, stage):
    raw = spark.read.options(header=True, mode="FAILFAST").csv(source.as_posix())
    impressions = raw.select(
        F.col("id").alias("impression_id"), F.col("click").cast("int").alias("click"), "hour", "site_id",
        F.when(F.col("hour").rlike(r"^[0-9]{6}(0[0-9]|1[0-9]|2[0-3])$"),
               F.to_date(F.substring("hour", 1, 6), "yyMMdd")).alias("day"),
    )
    impressions_path = (stage / "impressions").as_posix()
    sites_path = (stage / "sites").as_posix()
    impressions.write.partitionBy("day").parquet(impressions_path)
    saved_impressions = spark.read.parquet(impressions_path)
    stats = saved_impressions.agg(
        F.count("*").alias("rows"), F.countDistinct("day").alias("dates"),
        F.sum(F.when(F.col("day").isNotNull() & (F.length(F.trim("site_id")) > 0)
                     & F.col("impression_id").isNotNull() & F.col("click").isin(0, 1), 1)
              .otherwise(0)).alias("valid_rows"),
        F.min("day").alias("first_day"), F.max("day").alias("last_day"),
    ).first()
    if not stats.rows or stats.rows != stats.valid_rows:
        raise ValueError(f"Invalid Avazu impressions {stats}")

    saved_impressions.select("day", "site_id").distinct().write.partitionBy("day").parquet(sites_path)
    sites = spark.read.parquet(sites_path)
    matches = saved_impressions.join(sites, ["day", "site_id"], "inner").count()
    if matches != stats.rows:
        raise ValueError(f"Avazu join returned {matches} matches for {stats.rows} impressions")
    return {
        "dataset": "avazu", "owner": "Shiva",
        "source": "https://www.kaggle.com/competitions/avazu-ctr-prediction/data",
        "source_file": source.name,
        "join_key": ["day", "site_id"], "batch_column": "day",
        "impression_rows": stats.rows, "site_rows": sites.count(), "exact_join_pairs": matches,
        "daily_batches": stats.dates, "first_batch": str(stats.first_day), "last_batch": str(stats.last_day),
    }


def prepare_uci_clickstream(spark, source, stage):
    raw = (spark.read.schema(UCI_CLICKSTREAM_SCHEMA)
           .options(header=True, sep=";", mode="FAILFAST", enforceSchema=False)
           .csv(source.as_posix()))
    clicks = raw.select(
        F.make_date("year", "month", "day").alias("day"),
        F.col("session ID").alias("session_id"), F.col("order").alias("click_order"),
        F.col("page 1 (main category)").alias("category_id"),
        F.col("page 2 (clothing model)").alias("product_code"),
        F.col("model photography").alias("model_photography"),
        F.col("price 2").alias("price_above_category_average"),
        "country", "colour", "location", "price", "page",
    )
    clicks_path = (stage / "clicks").as_posix()
    products_path = (stage / "daily_products").as_posix()
    keys = ["day", "product_code"]

    clicks.repartition("day").write.partitionBy("day").parquet(clicks_path)
    saved_clicks = spark.read.parquet(clicks_path)
    stats = saved_clicks.agg(
        F.count("*").alias("rows"),
        F.countDistinct("session_id", "click_order").alias("unique_clicks"),
        F.sum(F.when(F.col("day").isNotNull() & (F.length(F.trim("product_code")) > 0), 1)
              .otherwise(0)).alias("valid_keys"),
    ).first()
    if (stats.rows, stats.unique_clicks, stats.valid_keys) != (165_474,) * 3:
        raise ValueError(f"Unexpected UCI clickstream readback {stats}")

    saved_clicks.select(*keys).distinct().repartition("day").write.partitionBy("day").parquet(products_path)
    products = spark.read.parquet(products_path)
    clicks_by_day = {str(row.day): row["count"] for row in saved_clicks.groupBy("day").count().collect()}
    matches = saved_clicks.join(products, keys, "inner")
    matches_by_day = {str(row.day): row["count"] for row in matches.groupBy("day").count().collect()}
    if matches_by_day != clicks_by_day:
        raise ValueError("UCI clickstream join must return one match per click on every day")

    return {
        "dataset": "uci_clickstream", "owner": "Shiva",
        "source_title": "Clickstream Data for Online Shopping",
        "source": "https://doi.org/10.24432/C5QK7X", "source_archive": UCI_CLICKSTREAM_ARCHIVE,
        "license": "CC BY 4.0", "license_url": "https://creativecommons.org/licenses/by/4.0/",
        "source_file": source.name, "source_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        "join_key": keys, "batch_column": "day", "physical_partition": "day",
        "click_identity": ["session_id", "click_order"], "click_rows": stats.rows,
        "daily_product_rows": products.count(), "exact_join_pairs": sum(matches_by_day.values()),
        "daily_batches": len(matches_by_day), "first_batch": min(matches_by_day),
        "last_batch": max(matches_by_day), "exact_join_pairs_by_day": dict(sorted(matches_by_day.items())),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    datasets = {
        "tpch": ("tpch_sf1", prepare_tpch),
        "avazu": ("avazu", prepare_avazu),
        "uci_clickstream": ("uci_clickstream", prepare_uci_clickstream),
    }
    parser.add_argument("dataset", choices=datasets)
    parser.add_argument("source", type=Path, help="DBGEN .tbl directory, Avazu training archive, or UCI CSV")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    name, prepare = datasets[args.dataset]
    output = args.output.resolve() if args.output else PROJECT / "data" / name
    if output.exists():
        parser.error(f"Output already exists: {output}")
    source = args.source.resolve(strict=True)
    output.parent.mkdir(parents=True, exist_ok=True)
    spark = SparkSession.builder.appName(f"phase1-{name}").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        with TemporaryDirectory(prefix=f".{name}-", dir=output.parent) as temporary:
            stage = Path(temporary) / "data"
            stage.mkdir()
            record = prepare(spark, source, stage)
            (stage / "parameters.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
            stage.rename(output)
            print(json.dumps(record, indent=2), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
