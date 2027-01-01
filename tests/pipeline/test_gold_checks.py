from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark_scale_lab.pipeline.gold import silver_to_bars
from pyspark_scale_lab.pipeline.gold_checks import bar_violations, trade_count_mismatches
from pyspark_scale_lab.pipeline.silver import to_silver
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


def test_vwap_rounded_below_low_is_caught(spark: SparkSession) -> None:
    # Real PEPE bar of 2025-01-08 14:00 as stored with a 6-decimal vwap.
    bars = spark.createDataFrame(
        [
            (
                Decimal("0.00001810"),
                Decimal("0.00001813"),
                Decimal("0.00001807"),
                Decimal("0.00001810"),
                Decimal("0.000018"),
                Decimal("1"),
                Decimal("1"),
                Decimal("0"),
            )
        ],
        "open decimal(20,8), high decimal(20,8), low decimal(20,8), close decimal(20,8), "
        "vwap decimal(38,6), volume decimal(30,8), buy_volume decimal(30,8), sell_volume decimal(30,8)",
    )

    assert bar_violations(bars)["vwap_out_of_range"] == 1


def test_vwap_keeps_sub_cent_precision(spark: SparkSession) -> None:
    trades = to_silver(
        make_trades(
            spark,
            [
                ("PEPEUSDT", 1, DAY_START_US, "0.00001807", "1"),
                ("PEPEUSDT", 2, DAY_START_US + SECOND_US, "0.00001815", "1"),
            ],
        )
    )

    [bar] = silver_to_bars(trades).collect()

    assert bar.vwap == Decimal("0.000018110000")
