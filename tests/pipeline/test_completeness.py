from pyspark.sql import SparkSession

from pyspark_scale_lab.pipeline.completeness import id_ranges, with_gaps
from pyspark_scale_lab.pipeline.silver import to_silver
from tests.factories import DAY_START_US, make_trades

FEB_START_US = DAY_START_US + 31 * 86_400 * 1_000_000


def test_gaps_inside_and_between_months(spark: SparkSession) -> None:
    trades = to_silver(
        make_trades(
            spark,
            [
                ("BTCUSDT", 1, DAY_START_US, "100", "1"),
                ("BTCUSDT", 2, DAY_START_US, "100", "1"),
                ("BTCUSDT", 4, DAY_START_US, "100", "1"),  # id 3 missing in January
                ("BTCUSDT", 6, FEB_START_US, "100", "1"),  # id 5 missing between months
                ("ETHUSDT", 1, DAY_START_US, "100", "1"),
            ],
        )
    )

    rows = {(r.symbol, r.month.month): r for r in with_gaps(id_ranges(trades)).collect()}

    assert rows[("BTCUSDT", 1)].missing_inside == 1
    assert rows[("BTCUSDT", 1)].missing_before is None
    assert rows[("BTCUSDT", 2)].missing_before == 1
    assert rows[("ETHUSDT", 1)].missing_inside == 0
