"""Benchmark: the same sorted week of silver written with three Parquet row-group sizes."""

import argparse
import time
from datetime import date, timedelta

from pyspark_scale_lab.bench.sort import copy_window
from pyspark_scale_lab.pipeline.silver import SILVER_TRADES
from pyspark_scale_lab.session import build_spark

ROW_GROUP_MB = (128, 32, 8)


def row_group_table(mb: int) -> str:
    return f"{SILVER_TRADES}_rg_{mb}"


def main() -> None:
    parser = argparse.ArgumentParser(description="Write one week of silver with each row-group size.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First day, inclusive")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="Last day, inclusive")
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    args = parser.parse_args()

    spark = build_spark(
        "bench-row-groups",
        args.warehouse,
        master="local[*]" if args.catalog == "hadoop" else None,
        catalog=args.catalog,
    )
    for mb in ROW_GROUP_MB:
        table = row_group_table(mb)
        properties = {"write.parquet.row-group-size-bytes": str(mb * 1024 * 1024)}
        began = time.perf_counter()
        copy_window(
            spark, SILVER_TRADES, table, "symbol, event_ts", args.start, args.end + timedelta(days=1), properties
        )
        seconds = time.perf_counter() - began
        # Read tasks planned for a full scan: a file can only be split at row-group boundaries.
        tasks = spark.table(table).rdd.getNumPartitions()
        print(f"row_group_mb={mb} write_seconds={seconds:.1f} read_tasks={tasks}")
    spark.stop()


if __name__ == "__main__":
    main()
