"""Small-files demo: one day landed as 24 hourly appends, then compacted and its snapshots expired."""

import argparse
from datetime import UTC, date, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark_scale_lab.bench.sort import copy_window
from pyspark_scale_lab.pipeline.maintenance import compact, expire_snapshots
from pyspark_scale_lab.pipeline.silver import SILVER_TRADES
from pyspark_scale_lab.session import build_spark

SMALL_FILES_TABLE = f"{SILVER_TRADES}_small_files"


def land_hourly(spark: SparkSession, source: str, target: str, day: date) -> None:
    """Simulate hourly incremental ingestion: one append, so one commit and one file, per hour."""
    # Empty window: creates the target with the source schema and the silver write order.
    copy_window(spark, source, target, "symbol, event_ts", day, day)
    for hour in range(24):
        lo = F.lit(f"{day} {hour:02d}:00:00").cast("timestamp")
        hi = lo + F.expr("INTERVAL 1 HOUR")
        spark.table(source).where((F.col("event_ts") >= lo) & (F.col("event_ts") < hi)).writeTo(target).append()


def main() -> None:
    parser = argparse.ArgumentParser(description="Land a day as hourly appends, or compact it.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--action", required=True, choices=["land", "maintain"])
    parser.add_argument("--day", type=date.fromisoformat, default=date(2025, 1, 13))
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    args = parser.parse_args()

    local = args.catalog == "hadoop"
    spark = build_spark(
        "small-files",
        args.warehouse,
        master="local[*]" if local else None,
        extra_conf={"spark.driver.memory": "6g"} if local else None,
        catalog=args.catalog,
    )
    if args.action == "land":
        land_hourly(spark, SILVER_TRADES, SMALL_FILES_TABLE, args.day)
    else:
        print("compact:", compact(spark, SMALL_FILES_TABLE))
        print("expire:", expire_snapshots(spark, SMALL_FILES_TABLE, older_than=datetime.now(UTC)))
    spark.stop()


if __name__ == "__main__":
    main()
