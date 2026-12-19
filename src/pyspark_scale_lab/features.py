from pyspark.sql import DataFrame, Window, WindowSpec
from pyspark.sql import functions as F


def by_symbol() -> WindowSpec:
    """One symbol at a time, in time order."""
    return Window.partitionBy("symbol").orderBy("minute")


def add_returns(bars: DataFrame) -> DataFrame:
    """Add the 1-minute simple return. Null on the first bar of each symbol."""
    prev_close = F.lag("close").over(by_symbol())
    return bars.withColumn("ret_1m", ((F.col("close") - prev_close) / prev_close).cast("double"))


def trailing_minutes(n: int) -> WindowSpec:
    """Bars of the same symbol in the last n minutes, current minute included."""
    return Window.partitionBy("symbol").orderBy(F.col("minute").cast("long")).rangeBetween(-(n - 1) * 60, 0)


def add_rolling_vwap(bars: DataFrame, minutes: int = 5) -> DataFrame:
    """Volume-weigted averqge price over a time range, robust to minutes without trades."""
    w = trailing_minutes(minutes)
    return bars.withColumn(f"vwap_{minutes}m", F.sum("notional").over(w) / F.sum("volume").over(w))
