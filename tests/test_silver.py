from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark_scale_lab.silver import create_trades_table, merge_trades, to_silver
from tests.factories import DAY_START_US, SECOND_US, make_trades

DAY_US = 86_400 * SECOND_US


def test_to_silver_keeps_exact_microseconds(spark: SparkSession) -> None:
    trades = make_trades(spark, [("BTCUSDT", 1, DAY_START_US + 123, "100", "1")])
    row = to_silver(trades).select(F.unix_micros("event_ts").alias("us")).collect()[0]

    assert row["us"] == DAY_START_US + 123


def test_silver_table_has_one_partition_per_day(spark: SparkSession) -> None:
    table = "lab.test.silver_partitions"
    create_trades_table(spark, table)
    trades = make_trades(
        spark,
        [
            ("BTCUSDT", 1, DAY_START_US, "100", "1"),
            ("ETHUSDT", 2, DAY_START_US + 10 * SECOND_US, "10", "1"),
            ("BTCUSDT", 3, DAY_START_US + DAY_US, "101", "1"),
        ],
    )
    to_silver(trades).writeTo(table).append()

    days = sorted(r["partition"]["event_ts_day"] for r in spark.table(f"{table}.partitions").collect())
    assert days == [date(2025, 1, 1), date(2025, 1, 2)]


def test_merge_is_idempotent_and_adds_only_new_trades(spark: SparkSession) -> None:
    table = "lab.test.silver_merge"
    create_trades_table(spark, table)
    first = to_silver(
        make_trades(
            spark, [("BTCUSDT", 1, DAY_START_US, "100", "1"), ("BTCUSDT", 2, DAY_START_US + SECOND_US, "101", "1")]
        )
    )
    overlap = to_silver(
        make_trades(
            spark,
            [
                ("BTCUSDT", 2, DAY_START_US + SECOND_US, "101", "1"),
                ("BTCUSDT", 3, DAY_START_US + 2 * SECOND_US, "102", "1"),
            ],
        )
    )

    merge_trades(spark, first, table)
    merge_trades(spark, first, table)
    merge_trades(spark, overlap, table)

    ids = sorted(r["trade_id"] for r in spark.table(table).collect())
    assert ids == [1, 2, 3]
