from pyspark.sql import SparkSession

from pyspark_scale_lab.bench.shuffle import dedup_counts
from pyspark_scale_lab.pipeline.silver import to_silver
from tests.factories import DAY_START_US, SECOND_US, make_trades


def test_dedup_counts_drops_repeated_trade_keys(spark: SparkSession) -> None:
    rows = [
        ("BTCUSDT", 1, DAY_START_US, "100", "1"),
        ("BTCUSDT", 1, DAY_START_US, "100", "1"),
        ("BTCUSDT", 2, DAY_START_US + SECOND_US, "101", "1"),
        ("ETHUSDT", 1, DAY_START_US, "10", "1"),
    ]

    counts = {r["symbol"]: r["count"] for r in dedup_counts(to_silver(make_trades(spark, rows))).collect()}

    assert counts == {"BTCUSDT": 2, "ETHUSDT": 1}
