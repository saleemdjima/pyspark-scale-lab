"""Silver layer: validated, typed trades in an Iceberg table partitioned by day."""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_scale_lab.job import read_trades, validate_trades
from pyspark_scale_lab.session import build_spark

SILVER_TRADES = "lab.silver.trades"


def create_trades_table(spark: SparkSession, table: str) -> None:
    """Create the trades table: hidden day partitioning, sorted by symbol then time inside each day."""
    namespace = table.rsplit(".", 1)[0]
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            symbol STRING,
            trade_id BIGINT,
            event_ts TIMESTAMP,
            price DECIMAL(20, 8),
            quantity DECIMAL(20, 8),
            is_buyer_maker BOOLEAN,
            is_best_match BOOLEAN
        )
        USING iceberg
        PARTITIONED BY (days(event_ts))
        TBLPROPERTIES ('format-version' = '2')
    """)
    # Hash on the day, local sort: one task per day (AQE splits large days), no global range sort.
    spark.sql(f"ALTER TABLE {table} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY symbol, event_ts")


def evolve_trades_table(spark: SparkSession, table: str) -> None:
    """Add columns introduced after the table was created: metadata only, no data file rewritten."""
    if "is_best_match" not in spark.table(table).columns:
        spark.sql(f"ALTER TABLE {table} ADD COLUMN is_best_match BOOLEAN AFTER is_buyer_maker")


def to_silver(trades: DataFrame) -> DataFrame:
    """Keep the silver columns and turn epoch microseconds into a timestamp."""
    return trades.select(
        "symbol",
        "trade_id",
        F.timestamp_micros("event_time_us").alias("event_ts"),
        "price",
        "quantity",
        "is_buyer_maker",
        "is_best_match",
    )


def merge_trades(spark: SparkSession, trades: DataFrame, table: str) -> None:
    """Insert only trades not already in the table, so a rerun adds nothing."""
    trades.createOrReplaceTempView("incoming_trades")
    # event_ts is the partition source: it lets Spark prune target days, the key alone would not.
    spark.sql(f"""
        MERGE INTO {table} AS target
        USING incoming_trades AS source
        ON target.symbol = source.symbol
           AND target.trade_id = source.trade_id
           AND target.event_ts = source.event_ts
        WHEN NOT MATCHED THEN INSERT *
    """)


def main() -> None:
    parser = argparse.ArgumentParser(description="Load raw trade CSVs into lab.silver.trades.")
    parser.add_argument("--input", required=True, help="Folder with one subfolder per symbol")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI, e.g. file:///abs/path")
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    args = parser.parse_args()

    local = args.catalog == "hadoop"
    spark = build_spark(
        "silver-trades",
        args.warehouse,
        master="local[*]" if local else None,
        extra_conf={"spark.driver.memory": "6g"} if local else None,
        catalog=args.catalog,
    )
    trades = read_trades(spark, args.input, has_header=False)
    validate_trades(trades)  # fail fast before writing anything

    create_trades_table(spark, SILVER_TRADES)
    evolve_trades_table(spark, SILVER_TRADES)  # before MERGE: INSERT * needs matching columns
    merge_trades(spark, to_silver(trades), SILVER_TRADES)
    spark.stop()


if __name__ == "__main__":
    main()
