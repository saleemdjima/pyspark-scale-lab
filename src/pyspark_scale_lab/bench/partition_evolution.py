"""Partition evolution: a day-partitioned copy switched to hourly partitions for the days that follow."""

import argparse
from datetime import date, timedelta

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F

from pyspark_scale_lab.bench.sort import copy_window
from pyspark_scale_lab.pipeline.silver import SILVER_TRADES
from pyspark_scale_lab.session import build_spark

EVOLVED_TABLE = f"{SILVER_TRADES}_part_evolution"


def in_window(start: date, end: date) -> Column:
    """[start, end) on event_ts; strings are cast in the session time zone (UTC)."""
    lo = F.lit(f"{start} 00:00:00").cast("timestamp")
    hi = F.lit(f"{end} 00:00:00").cast("timestamp")
    return (F.col("event_ts") >= lo) & (F.col("event_ts") < hi)


def evolve_to_hourly(spark: SparkSession, table: str) -> None:
    """Metadata-only change: files already written keep the day spec, new files use hours."""
    spark.sql(f"ALTER TABLE {table} REPLACE PARTITION FIELD event_ts_day WITH hours(event_ts)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Day-partitioned copy, then hourly partitions from --switch on.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First day, inclusive")
    parser.add_argument("--switch", required=True, type=date.fromisoformat, help="First hourly day")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="Last day, inclusive")
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    args = parser.parse_args()

    local = args.catalog == "hadoop"
    spark = build_spark(
        "partition-evolution",
        args.warehouse,
        master="local[*]" if local else None,
        extra_conf={"spark.driver.memory": "6g"} if local else None,
        catalog=args.catalog,
    )
    copy_window(spark, SILVER_TRADES, EVOLVED_TABLE, "symbol, event_ts", args.start, args.switch)
    evolve_to_hourly(spark, EVOLVED_TABLE)
    new_days = spark.table(SILVER_TRADES).where(in_window(args.switch, args.end + timedelta(days=1)))
    new_days.writeTo(EVOLVED_TABLE).append()
    spark.stop()


if __name__ == "__main__":
    main()
