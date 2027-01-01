from datetime import date

from pyspark.sql import SparkSession

from pyspark_scale_lab.bench.sort import copy_window
from pyspark_scale_lab.pipeline.silver import create_trades_table, merge_trades, to_silver
from tests.factories import DAY_START_US, SECOND_US, make_trades

DAY_US = 86_400 * SECOND_US


def test_copy_window_keeps_only_the_requested_days(spark: SparkSession) -> None:
    source, target = "lab.bench.source", "lab.bench.by_time"
    create_trades_table(spark, source)
    rows = [
        ("BTCUSDT", 1, DAY_START_US, "100", "1"),
        ("ETHUSDT", 2, DAY_START_US + SECOND_US, "10", "1"),
        ("BTCUSDT", 3, DAY_START_US + DAY_US, "101", "1"),
    ]
    merge_trades(spark, to_silver(make_trades(spark, rows)), source)

    copy_window(spark, source, target, "event_ts", date(2025, 1, 1), date(2025, 1, 2))

    ids = sorted(r["trade_id"] for r in spark.table(target).collect())
    assert ids == [1, 2]
    assert spark.table(target).columns == spark.table(source).columns
