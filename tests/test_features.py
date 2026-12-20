import math
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark_scale_lab.features import (
    add_gaps,
    add_imbalance,
    add_realized_vol,
    add_returns,
    add_rolling_vwap,
    add_trade_intensity,
    resample_bars,
    top_minutes_by_volume,
)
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


def test_gaps_count_missing_minutes_on_both_sides(spark: SparkSession) -> None:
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


def test_top_minutes_break_volume_ties_by_earlier_minute(spark: SparkSession) -> None:
    trades = make_trades(
        spark,
        [
            ("BTCUSDT", 1, DAY_START_US, "100", "5"),
            ("BTCUSDT", 2, DAY_START_US + MINUTE_US, "100", "1"),
            ("BTCUSDT", 3, DAY_START_US + 2 * MINUTE_US, "100", "5"),
            ("BTCUSDT", 4, DAY_START_US + 3 * MINUTE_US, "100", "5"),  # tied, but cut by n=2
        ],
    )
    rows = (
        top_minutes_by_volume(build_bars(trades), n=2)
        .select(F.date_format("minute", "HH:mm").alias("hhmm"), "volume_rank")
        .orderBy("volume_rank")
        .collect()
    )

    assert [(r["hhmm"], r["volume_rank"]) for r in rows] == [("00:00", 1), ("00:02", 2)]


def test_hourly_bars_take_first_open_last_close_and_recompute_vwap(spark: SparkSession) -> None:
    trades = make_trades(
        spark,
        [
            ("BTCUSDT", 1, DAY_START_US, "100", "1"),
            ("BTCUSDT", 2, DAY_START_US + 59 * MINUTE_US, "200", "3"),
            ("BTCUSDT", 3, DAY_START_US + 60 * MINUTE_US, "50", "1"),  # next hour
        ],
    )
    rows = resample_bars(build_bars(trades)).orderBy("bucket").collect()

    assert len(rows) == 2
    first = rows[0]
    assert (first["open"], first["close"]) == (Decimal("100"), Decimal("200"))
    assert (first["high"], first["low"]) == (Decimal("200"), Decimal("100"))
    assert first["volume"] == Decimal("4")
    assert first["vwap"] == Decimal("175")


def test_trade_intensity_uses_window_totals(spark: SparkSession) -> None:
    trades = make_trades(
        spark,
        [
            ("BTCUSDT", 1, DAY_START_US, "100", "1"),
            ("BTCUSDT", 2, DAY_START_US + SECOND_US, "100", "1"),
            ("BTCUSDT", 3, DAY_START_US + 2 * SECOND_US, "100", "1"),
            ("BTCUSDT", 4, DAY_START_US + MINUTE_US, "100", "5"),
        ],
    )
    rows = add_trade_intensity(build_bars(trades)).orderBy("minute").collect()

    assert [r["trades_per_min_5m"] for r in rows] == pytest.approx([0.6, 0.8])  # 3/5, then 4/5
    assert [r["avg_trade_size_5m"] for r in rows] == pytest.approx([1.0, 2.0])  # 8/4, not the mean of 1 and 5
