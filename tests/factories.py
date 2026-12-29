"""Test data builders shared by all test modules."""

from decimal import Decimal
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import BooleanType, DecimalType, LongType, StringType, StructField, StructType

from pyspark_scale_lab.job import with_time_columns

# 2025-01-01T00:00:00Z in microseconds since epoch
DAY_START_US = 1_735_689_600_000_000
SECOND_US = 1_000_000

TRADE_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), False),
        StructField("trade_id", LongType(), False),
        StructField("event_time_us", LongType(), False),
        StructField("price", DecimalType(20, 8), False),
        StructField("quantity", DecimalType(20, 8), False),
        StructField("is_buyer_maker", BooleanType(), True),
        StructField("is_best_match", BooleanType(), True),
    ]
)


def to_trade_row(
    symbol: str,
    trade_id: int,
    event_time_us: int,
    price: str,
    quantity: str,
    is_buyer_maker: bool = False,
    is_best_match: bool = True,
) -> tuple[str, int, int, Decimal, Decimal, bool, bool]:
    """Convert a tuple of strings to a typed trade row."""
    return (symbol, trade_id, event_time_us, Decimal(price), Decimal(quantity), is_buyer_maker, is_best_match)


def make_trades(spark: SparkSession, rows: list[tuple[Any, ...]]) -> DataFrame:
    """Create a DataFrame of trades from a list of tuples, with the correct schema and time columns."""
    typed = [to_trade_row(*row) for row in rows]
    return with_time_columns(spark.createDataFrame(typed, TRADE_SCHEMA))
