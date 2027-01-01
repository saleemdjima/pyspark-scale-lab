from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from pyspark_scale_lab.bench.join import enrich, join_operator, timed_collect
from pyspark_scale_lab.pipeline.silver import to_silver
from tests.factories import DAY_START_US, SECOND_US, make_trades


@pytest.mark.parametrize(("hint", "operator"), [("broadcast", "BroadcastHashJoin"), ("merge", "SortMergeJoin")])
def test_hint_picks_the_join_and_keeps_the_result(spark: SparkSession, hint: str, operator: str) -> None:
    trades = to_silver(
        make_trades(
            spark,
            [
                ("BTCUSDT", 1, DAY_START_US, "100.01", "2"),
                ("BTCUSDT", 2, DAY_START_US + SECOND_US, "100.005", "1"),  # off the 0.01 grid
                ("ETHUSDT", 3, DAY_START_US, "3000", "1"),
            ],
        )
    )
    symbols = spark.createDataFrame(
        [("BTCUSDT", "BTC", Decimal("0.01")), ("ETHUSDT", "ETH", Decimal("0.01"))],
        "symbol string, base_asset string, tick_size decimal(20, 8)",
    )
    query = enrich(trades, symbols, hint)

    _, rows = timed_collect(query)

    assert join_operator(query) == operator
    assert [(r[0], r[1], r[3]) for r in rows] == [("BTC", 2, 1), ("ETH", 1, 0)]
