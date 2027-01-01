"""Benchmark: the same week of silver written sorted by symbol vs in arrival (time) order."""

import argparse
from datetime import date, timedelta

import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.functions import partitioning

from pyspark_scale_lab.pipeline.silver import SILVER_TRADES
from pyspark_scale_lab.session import build_spark

# Table suffix -> write order; only the order differs between the two copies.
LAYOUTS = {"by_symbol": "symbol, event_ts", "by_time": "event_ts"}


def copy_window(
    spark: SparkSession,
    source: str,
    target: str,
    order: str,
    start: date,
    end: date,
    properties: dict[str, str] | None = None,
) -> None:
    """Rewrite [start, end) of source into a fresh day-partitioned table with the given write order."""
    # Strings cast in the session time zone (UTC); a naive Python datetime would use the system zone.
    lo = F.lit(f"{start} 00:00:00").cast("timestamp")
    hi = F.lit(f"{end} 00:00:00").cast("timestamp")
    trades = spark.table(source)
    # Empty table with the source schema, so the write order is set before any data lands.
    writer = (
        trades.limit(0)
        .writeTo(target)
        .using("iceberg")
        .partitionedBy(partitioning.days("event_ts"))
        .tableProperty("format-version", "2")
    )
    # Extra properties (e.g. Parquet row-group size) must be set before the first data file.
    for key, value in (properties or {}).items():
        writer = writer.tableProperty(key, value)
    writer.createOrReplace()
    spark.sql(f"ALTER TABLE {target} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY {order}")
    trades.where((F.col("event_ts") >= lo) & (F.col("event_ts") < hi)).writeTo(target).append()


def main() -> None:
    parser = argparse.ArgumentParser(description="Write one window of silver in each benchmark layout.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First day, inclusive")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="Last day, inclusive")
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    args = parser.parse_args()

    local = args.catalog == "hadoop"
    spark = build_spark(
        "bench-sort",
        args.warehouse,
        master="local[*]" if local else None,
        extra_conf={"spark.driver.memory": "6g"} if local else None,
        catalog=args.catalog,
    )
    for suffix, order in LAYOUTS.items():
        copy_window(spark, SILVER_TRADES, f"{SILVER_TRADES}_{suffix}", order, args.start, args.end + timedelta(days=1))
    spark.stop()


if __name__ == "__main__":
    main()
