from datetime import date

from pyspark.sql import SparkSession

from pyspark_scale_lab.pipeline.gold import create_bars_table, rebuild_days
from pyspark_scale_lab.pipeline.silver import create_trades_table, merge_trades, to_silver
from tests.factories import DAY_START_US, SECOND_US, make_trades

DAY_US = 86_400 * SECOND_US


def test_rebuild_replaces_only_the_requested_day(spark: SparkSession) -> None:
    silver, gold = "lab.test.gold_silver", "lab.test.gold_bars"
    create_trades_table(spark, silver)
    create_bars_table(spark, gold)
    day1 = [("BTCUSDT", 1, DAY_START_US, "100", "1")]
    day2 = [("BTCUSDT", 2, DAY_START_US + DAY_US, "200", "1")]
    merge_trades(spark, to_silver(make_trades(spark, day1 + day2)), silver)
    rebuild_days(spark, date(2025, 1, 1), date(2025, 1, 3), silver, gold)

    # A late trade lands on day 2 only, then day 2 alone is rebuilt.
    late = [("BTCUSDT", 3, DAY_START_US + DAY_US + 30 * SECOND_US, "210", "1")]
    merge_trades(spark, to_silver(make_trades(spark, late)), silver)
    rebuild_days(spark, date(2025, 1, 2), date(2025, 1, 3), silver, gold)

    bars = {r["close"]: r["trade_count"] for r in spark.table(gold).collect()}
    assert bars == {100: 1, 210: 2}
