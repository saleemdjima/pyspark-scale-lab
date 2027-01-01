"""Completeness check: Binance trade ids are consecutive per symbol, so any gap is a missing trade."""

import argparse

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from pyspark_scale_lab.pipeline.silver import SILVER_TRADES
from pyspark_scale_lab.session import build_spark


def id_ranges(trades: DataFrame) -> DataFrame:
    """Per symbol and UTC month: trade count, first and last trade id."""
    return trades.groupBy("symbol", F.date_trunc("month", "event_ts").alias("month")).agg(
        F.count("*").alias("trades"),
        F.min("trade_id").alias("first_id"),
        F.max("trade_id").alias("last_id"),
    )


def with_gaps(ranges: DataFrame) -> DataFrame:
    """Missing ids inside each month (negative: duplicates) and between a month and the previous one."""
    previous_last = F.lag("last_id").over(Window.partitionBy("symbol").orderBy("month"))
    return ranges.withColumns(
        {
            "missing_inside": F.col("last_id") - F.col("first_id") + 1 - F.col("trades"),
            # NULL for a symbol's first month: nothing to compare with.
            "missing_before": F.col("first_id") - previous_last - 1,
        }
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Fail if lab.silver.trades misses or repeats trade ids.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    args = parser.parse_args()

    spark = build_spark(
        "completeness", args.warehouse, master="local[*]" if args.catalog == "hadoop" else None, catalog=args.catalog
    )
    report = with_gaps(id_ranges(spark.table(SILVER_TRADES))).orderBy("symbol", "month").collect()
    for row in report:
        print(
            row.symbol, row.month.date(), row.trades, row.first_id, row.last_id, row.missing_inside, row.missing_before
        )
    gaps = [r for r in report if r.missing_inside != 0 or (r.missing_before or 0) != 0]
    spark.stop()
    if gaps:
        raise SystemExit(f"{len(gaps)} symbol-months have missing or duplicated trade ids")


if __name__ == "__main__":
    main()
