"""Reference layer: one row per symbol from a Binance exchangeInfo snapshot."""

import argparse
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from pyspark_scale_lab.session import build_spark

REF_SYMBOLS = "lab.ref.symbols"

# Only the fields we use: the reader ignores the rest, and a missing one fails the job.
FILTER = StructType(
    [
        StructField("filterType", StringType()),
        StructField("tickSize", StringType()),
        StructField("stepSize", StringType()),
        StructField("minNotional", StringType()),
    ]
)
SYMBOL = StructType(
    [
        StructField("symbol", StringType()),
        StructField("status", StringType()),
        StructField("baseAsset", StringType()),
        StructField("quoteAsset", StringType()),
        StructField("filters", ArrayType(FILTER)),
    ]
)
EXCHANGE_INFO_SCHEMA = StructType([StructField("symbols", ArrayType(SYMBOL))])


def read_exchange_info(spark: SparkSession, path: str) -> DataFrame:
    """Read one exchangeInfo document (a single multi-line JSON object)."""
    return spark.read.schema(EXCHANGE_INFO_SCHEMA).option("multiLine", True).option("mode", "FAILFAST").json(path)


def filter_value(filter_type: str, field: str) -> Column:
    """One field of one exchange filter; filters is an array of differently shaped structs."""
    return F.element_at(F.filter("s.filters", lambda f: f["filterType"] == filter_type), 1)[field]


def to_symbols(raw: DataFrame, snapshot_date: date) -> DataFrame:
    """Flatten the symbols array to one typed row per symbol."""
    return raw.select(F.explode("symbols").alias("s")).select(
        F.col("s.symbol").alias("symbol"),
        F.col("s.status").alias("status"),
        F.col("s.baseAsset").alias("base_asset"),
        F.col("s.quoteAsset").alias("quote_asset"),
        filter_value("PRICE_FILTER", "tickSize").cast("decimal(20, 8)").alias("tick_size"),
        filter_value("LOT_SIZE", "stepSize").cast("decimal(20, 8)").alias("step_size"),
        filter_value("NOTIONAL", "minNotional").cast("decimal(20, 8)").alias("min_notional"),
        F.lit(snapshot_date).alias("snapshot_date"),
    )


def check_unique_symbols(symbols: DataFrame) -> None:
    """A dimension must have one row per key, or every join on it duplicates facts."""
    duplicates = symbols.groupBy("symbol").count().where("count > 1").count()
    if duplicates:
        raise ValueError(f"{duplicates} symbols appear more than once")


def main() -> None:
    parser = argparse.ArgumentParser(description="Replace lab.ref.symbols from an exchangeInfo snapshot.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--source", required=True, help="exchangeInfo JSON URI")
    parser.add_argument("--snapshot-date", required=True, type=date.fromisoformat)
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    args = parser.parse_args()

    spark = build_spark(
        "ref-symbols",
        args.warehouse,
        master="local[*]" if args.catalog == "hadoop" else None,
        catalog=args.catalog,
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.ref")
    symbols = to_symbols(read_exchange_info(spark, args.source), args.snapshot_date)
    check_unique_symbols(symbols)
    # Whole-table replace: the previous reference stays reachable as an Iceberg snapshot.
    symbols.writeTo(REF_SYMBOLS).using("iceberg").tableProperty("format-version", "2").createOrReplace()
    spark.stop()


if __name__ == "__main__":
    main()
