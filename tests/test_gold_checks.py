from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark_scale_lab.gold import silver_to_bars
from pyspark_scale_lab.gold_checks import bar_violations, trade_count_mismatches
from pyspark_scale_lab.silver import to_silver
from tests.factories import DAY_START_US, SECOND_US, make_trades

MINUTE_US = 60 * SECOND_US


def _trades(spark: SparkSession):
    return to_silver(
        make_trades(
            spark,
            [
                ("BTCUSDT", 1, DAY_START_US, "100", "1"),
                ("BTCUSDT", 2, DAY_START_US + SECOND_US, "102", "2"),
                ("BTCUSDT", 3, DAY_START_US + MINUTE_US, "101", "1"),
            ],
        )
    )


def test_clean_bars_pass(spark: SparkSession) -> None:
    trades = _trades(spark)
    bars = silver_to_bars(trades)

    assert not any(bar_violations(bars).values())
    assert trade_count_mismatches(trades, bars).count() == 0


def test_broken_bar_and_missing_minute_are_caught(spark: SparkSession) -> None:
    trades = _trades(spark)
    bars = silver_to_bars(trades)
    broken = bars.withColumn("open", F.col("high") + 1)  # open above high on every bar
    first_minute_only = bars.orderBy("minute").limit(1)  # gold lost the second minute

    assert bar_violations(broken)["open_out_of_range"] == 2
    [row] = trade_count_mismatches(trades, first_minute_only).collect()
    assert (row.silver_trades, row.gold_trades) == (3, 2)
