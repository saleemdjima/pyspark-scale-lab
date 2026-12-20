import math
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from pyspark_scale_lab.features import add_gaps, add_imbalance, add_realized_vol, add_returns, add_rolling_vwap
from pyspark_scale_lab.job import build_bars
from tests.factories import DAY_START_US, SECOND_US, make_trades

MINUTE_US = 60 * SECOND_US


def test_returns_use_previous_close_of_same_symbol(spark: SparkSession) -> None:
    trades = make_trades(
        spark,
        [
            ("BTCUSDT", 1, DAY_START_US, "100", "1"),
            ("BTCUSDT", 2, DAY_START_US + MINUTE_US, "110", "1"),
            ("BTCUSDT", 3, DAY_START_US + 2 * MINUTE_US, "99", "1"),
            ("ETHUSDT", 4, DAY_START_US + MINUTE_US, "50", "1"),
        ],
    )
    rows = add_returns(build_bars(trades)).orderBy("symbol", "minute").collect()

    assert rows[0]["ret_1m"] is None
    assert rows[1]["ret_1m"] == pytest.approx(0.10)
    assert rows[2]["ret_1m"] == pytest.approx(-0.10)
    assert rows[3]["ret_1m"] is None


def test_rolling_vwap_uses_time_range_not_row_count(spark: SparkSession) -> None:
    trades = make_trades(
        spark,
        [
            ("BTCUSDT", 1, DAY_START_US, "100", "1"),
            ("BTCUSDT", 2, DAY_START_US + MINUTE_US, "200", "1"),
            ("BTCUSDT", 3, DAY_START_US + 10 * MINUTE_US, "300", "2"),  # 9-minute gap
        ],
    )
    rows = add_rolling_vwap(build_bars(trades)).orderBy("minute").collect()

    assert [r["vwap_5m"] for r in rows] == [Decimal("100"), Decimal("150"), Decimal("300")]


def test_realized_vol_is_root_of_summed_squared_returns(spark: SparkSession) -> None:
    trades = make_trades(
        spark,
        [
            ("BTCUSDT", 1, DAY_START_US, "100", "1"),
            ("BTCUSDT", 2, DAY_START_US + MINUTE_US, "110", "1"),
            ("BTCUSDT", 3, DAY_START_US + 2 * MINUTE_US, "99", "1"),
        ],
    )
    rows = add_realized_vol(add_returns(build_bars(trades))).orderBy("minute").collect()

    assert rows[0]["rv_15m"] is None  # no return yet
    assert rows[1]["rv_15m"] == pytest.approx(0.10)  # sqrt(0.1²)
    assert rows[2]["rv_15m"] == pytest.approx(math.sqrt(0.02))  # sqrt(0.1² + 0.1²) ≈ 0.141


def test_imbalance_sums_buys_and_sells_over_the_window(spark: SparkSession) -> None:
    trades = make_trades(
        spark,
        [
            ("BTCUSDT", 1, DAY_START_US, "100", "3", False),  # aggressive buy
            ("BTCUSDT", 2, DAY_START_US, "100", "1", True),  # aggressive sell
            ("BTCUSDT", 3, DAY_START_US + MINUTE_US, "100", "2", True),  # aggressive sell
        ],
    )
    rows = add_imbalance(build_bars(trades)).orderBy("minute").collect()

    assert rows[0]["imbalance_5m"] == pytest.approx(0.5)  # (3 - 1) / 4
    assert rows[1]["imbalance_5m"] == pytest.approx(0.0)  # (3 - 5) / 6


def test_gqps_count_missing_minutes_on_both_sides(spark: SparkSession) -> None:
    trades = make_trades(
        spark,
        [
            ("BTCUSDT", 1, DAY_START_US, "100", "1"),
            ("BTCUSDT", 2, DAY_START_US + MINUTE_US, "100", "1"),
            ("BTCUSDT", 3, DAY_START_US + 5 * MINUTE_US, "100", "1"),  # minutes 2, 3, 4 missing
        ],
    )
    rows = add_gaps(build_bars(trades)).orderBy("minute").collect()

    assert [r["missing_before"] for r in rows] == [None, 0, 3]
    assert [r["missing_after"] for r in rows] == [0, 3, None]
