from decimal import Decimal

from pyspark.sql import SparkSession

from pyspark_scale_lab.bench.join import enrich
from pyspark_scale_lab.bench.skew import enrich_salted
from pyspark_scale_lab.pipeline.silver import to_silver
from tests.factories import DAY_START_US, SECOND_US, make_trades


def test_salted_join_matches_the_plain_join(spark: SparkSession) -> None:
    trades = to_silver(
        make_trades(
            spark,
            [
                ("BTCUSDT", 1, DAY_START_US, "100.01", "2"),
                ("BTCUSDT", 2, DAY_START_US + SECOND_US, "100.005", "1"),
                ("BTCUSDT", 7, DAY_START_US + 2 * SECOND_US, "100.02", "1"),
                ("ETHUSDT", 3, DAY_START_US, "3000", "1"),
            ],
        )
    )
    symbols = spark.createDataFrame(
        [("BTCUSDT", "BTC", Decimal("0.01")), ("ETHUSDT", "ETH", Decimal("0.01"))],
        "symbol string, base_asset string, tick_size decimal(20, 8)",
    )

    salted = sorted(tuple(r) for r in enrich_salted(trades, symbols, salts=4).collect())
    plain = sorted(tuple(r) for r in enrich(trades, symbols, "merge").collect())

    assert salted == plain
