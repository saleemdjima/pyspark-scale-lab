"""Gold layer: 1-minute bars rebuilt from silver, one whole day at a time."""

import argparse
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_scale_lab.job import build_bars, with_time_columns
from pyspark_scale_lab.pipeline.silver import SILVER_TRADES
from pyspark_scale_lab.session import build_spark

GOLD_BARS = "lab.gold.bars_1m"


def create_bars_table(spark: SparkSession, table: str) -> None:
    """Create the bars table; decimal types match what build_bars produces."""
    namespace = table.rsplit(".", 1)[0]
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            symbol STRING,
            minute TIMESTAMP,
            open DECIMAL(20, 8),
            high DECIMAL(20, 8),
            low DECIMAL(20, 8),
            close DECIMAL(20, 8),
            volume DECIMAL(30, 8),
            trade_count BIGINT,
            notional DECIMAL(38, 13),
            vwap DECIMAL(38, 12),
            buy_volume DECIMAL(30, 8),
            sell_volume DECIMAL(30, 8)
        )
        USING iceberg
        PARTITIONED BY (days(minute))
        TBLPROPERTIES ('format-version' = '2')
    """)


def silver_to_bars(silver: DataFrame) -> DataFrame:
    """Rebuild the columns build_bars expects, then aggregate to 1-minute bars."""
    trades = with_time_columns(silver.withColumn("event_time_us", F.unix_micros("event_ts")))
    return build_bars(trades).drop("trade_date")


def rebuild_days(spark: SparkSession, start: date, end: date, source: str, target: str) -> None:
    """Recompute whole days [start, end) from silver and replace only those partitions."""
    # Whole days from silver, never just the incoming batch: the overwrite replaces full partitions.
    silver = spark.table(source).where(
        (F.col("event_ts") >= F.lit(start.isoformat()).cast("timestamp"))
        & (F.col("event_ts") < F.lit(end.isoformat()).cast("timestamp"))
    )
    silver_to_bars(silver).writeTo(target).overwritePartitions()


def main() -> None:
    parser = argparse.ArgumentParser(description="Rebuild lab.gold.bars_1m for a range of days.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI, e.g. file:///abs/path")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First day, inclusive")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="Last day, inclusive")
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    args = parser.parse_args()

    local = args.catalog == "hadoop"
    spark = build_spark(
        "gold-bars",
        args.warehouse,
        master="local[*]" if local else None,
        extra_conf={"spark.driver.memory": "6g"} if local else None,
        catalog=args.catalog,
    )
    create_bars_table(spark, GOLD_BARS)
    rebuild_days(spark, args.start, args.end + timedelta(days=1), SILVER_TRADES, GOLD_BARS)
    spark.stop()


if __name__ == "__main__":
    main()
