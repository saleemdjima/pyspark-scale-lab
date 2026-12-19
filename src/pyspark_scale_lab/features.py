from pyspark.sql import DataFrame, Window, WindowSpec
from pyspark.sql import functions as F


def by_symbol() -> WindowSpec:
    """One symbol at a time, in time order."""
    return Window.partitionBy("symbol").orderBy("minute")


def add_returns(bars: DataFrame) -> DataFrame:
    """Add the 1-minute simple return. Null on the first bar of each symbol."""
    prev_close = F.lag("close").over(by_symbol())
    return bars.withColumn("ret_1m", ((F.col("close") - prev_close) / prev_close).cast("double"))
