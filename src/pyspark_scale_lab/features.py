from pyspark.sql import DataFrame, Window, WindowSpec
from pyspark.sql import functions as F

from pyspark_scale_lab.job import vwap


def by_symbol() -> WindowSpec:
    """One symbol at a time, in time order (epoch seconds, so range frames can reuse it)."""
    return Window.partitionBy("symbol").orderBy(F.col("minute").cast("long"))


def add_returns(bars: DataFrame) -> DataFrame:
    """Add the 1-minute simple return. Null on the first bar of each symbol."""
    prev_close = F.lag("close").over(by_symbol())
    return bars.withColumn("ret_1m", ((F.col("close") - prev_close) / prev_close).cast("double"))


def trailing_minutes(n: int) -> WindowSpec:
    """Bars of the same symbol in the last n minutes, current minute included."""
    return by_symbol().rangeBetween(-(n - 1) * 60, 0)


def add_rolling_vwap(bars: DataFrame, minutes: int = 5) -> DataFrame:
    """Volume-weigted average price over a time range, robust to minutes without trades."""
    w = trailing_minutes(minutes)
    return bars.withColumn(f"vwap_{minutes}m", vwap(F.sum("notional").over(w), F.sum("volume").over(w)))


def add_realized_vol(bars: DataFrame, minutes: int = 15) -> DataFrame:
    """Square root of the sum of squared 1-minute returns over the last n minutes. Needs ret_1m."""
    w = trailing_minutes(minutes)
    return bars.withColumn(f"rv_{minutes}m", F.sqrt(F.sum(F.col("ret_1m") ** 2).over(w)))


def add_imbalance(bars: DataFrame, minutes: int = 5) -> DataFrame:
    """Order-flow imbalance in [-1, 1]: (aggressive buys - aggressive selles) / total, over the last n minutes."""
    w = trailing_minutes(minutes)
    buys = F.sum("buy_volume").over(w)
    sells = F.sum("sell_volume").over(w)
    return bars.withColumn(f"imbalance_{minutes}m", ((buys - sells) / (buys + sells)).cast("double"))


def add_gaps(bars: DataFrame) -> DataFrame:
    """Number of missing minutes before and after each bar of the same symbol."""
    w = by_symbol()
    sec = F.col("minute").cast("long")
    return bars.withColumn("missing_before", ((sec - F.lag(sec).over(w)) / 60 - 1).cast("int")).withColumn(
        "missing_after", ((F.lead(sec).over(w) - sec) / 60 - 1).cast("int")
    )


def top_minutes_by_volume(bars: DataFrame, n: int = 3) -> DataFrame:
    """The n busiest minutes of each symbol and day. Ties go to the earlier minute."""
    w = Window.partitionBy("symbol", "trade_date").orderBy(F.desc("volume"), "minute")
    return bars.withColumn("volume_rank", F.row_number().over(w)).filter(F.col("volume_rank") <= n)


def resample_bars(bars: DataFrame, unit: str = "hour") -> DataFrame:
    """Roll 1-minute bars up to hour or day bars. Additive columns are summed, VWAP is recomputed."""
    return (
        bars.withColumn("bucket", F.date_trunc(unit, "minute"))
        .groupBy("symbol", "bucket")
        .agg(
            F.min_by("open", "minute").alias("open"),
            F.max("high").alias("high"),
            F.min("low").alias("low"),
            F.max_by("close", "minute").alias("close"),
            F.sum("volume").alias("volume"),
            F.sum("notional").alias("notional"),
            F.sum("trade_count").alias("trade_count"),
            F.sum("buy_volume").alias("buy_volume"),
            F.sum("sell_volume").alias("sell_volume"),
        )
        .withColumn("vwap", vwap(F.col("notional"), F.col("volume")))
    )


# trade intensity
def add_trade_intensity(bars: DataFrame, minutes: int = 5) -> DataFrame:
    """Trades per minute and average trade size over the last n minutes, to spot bursts of activity."""
    w = trailing_minutes(minutes)
    trades = F.sum("trade_count").over(w)
    return bars.withColumn(f"trades_per_min_{minutes}m", (trades / minutes).cast("double")).withColumn(
        f"avg_trade_size_{minutes}m", (F.sum("volume").over(w) / trades).cast("double")
    )
