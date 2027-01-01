"""Gold checks for a range of days: bar invariants, and trade counts reconciled with silver."""

import argparse
from datetime import date, timedelta

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from pyspark_scale_lab.pipeline.gold import GOLD_BARS
from pyspark_scale_lab.pipeline.silver import SILVER_TRADES
from pyspark_scale_lab.session import build_spark

PRICE_TYPE = "decimal(38, 12)"


def price(name: str) -> Column:
    """Prices compared in one explicit type: implicit coercion can drop decimals without a warning."""
    return F.col(name).cast(PRICE_TYPE)


def bar_rules() -> dict[str, Column]:
    """Each rule is true for a bad bar; built on call, since a Column needs an active Spark session."""
    return {
        "open_out_of_range": ~price("open").between(price("low"), price("high")),
        "close_out_of_range": ~price("close").between(price("low"), price("high")),
        "vwap_out_of_range": ~price("vwap").between(price("low"), price("high")),
        "volume_not_positive": F.col("volume") <= 0,
        "buy_sell_mismatch": F.col("buy_volume") + F.col("sell_volume") != F.col("volume"),
    }


def in_days(column: str, start: date, end: date) -> Column:
    """Rows whose `column` falls in the UTC days [start, end)."""
    return (F.col(column) >= F.lit(start.isoformat()).cast("timestamp")) & (
        F.col(column) < F.lit(end.isoformat()).cast("timestamp")
    )


def bar_violations(bars: DataFrame) -> dict[str, int]:
    """Number of bars breaking each rule, all rules in a single pass."""
    rules = bar_rules()
    row = bars.select([F.sum(rule.cast("long")).alias(name) for name, rule in rules.items()]).first()
    if row is None:
        raise RuntimeError("bar_violations returned no row")
    return {name: row[name] or 0 for name in rules}


def trade_count_mismatches(trades: DataFrame, bars: DataFrame) -> DataFrame:
    """Symbol-days whose silver trade count differs from gold's; a side missing a day counts as 0."""
    silver_days = trades.groupBy("symbol", F.to_date("event_ts").alias("day")).agg(F.count("*").alias("silver_trades"))
    gold_days = bars.groupBy("symbol", F.to_date("minute").alias("day")).agg(F.sum("trade_count").alias("gold_trades"))
    # Full outer join: a day present on one side only is exactly the error to find.
    return (
        silver_days.join(gold_days, ["symbol", "day"], "full")
        .fillna(0, ["silver_trades", "gold_trades"])
        .where(F.col("silver_trades") != F.col("gold_trades"))
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Fail if gold bars break an invariant or disagree with silver.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First day, inclusive")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="Last day, inclusive")
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    args = parser.parse_args()

    spark = build_spark(
        "gold-checks", args.warehouse, master="local[*]" if args.catalog == "hadoop" else None, catalog=args.catalog
    )
    end = args.end + timedelta(days=1)
    trades = spark.table(SILVER_TRADES).where(in_days("event_ts", args.start, end))
    bars = spark.table(GOLD_BARS).where(in_days("minute", args.start, end))

    violations = bar_violations(bars)
    mismatches = trade_count_mismatches(trades, bars).orderBy("day", "symbol").collect()
    print("bars:", bars.count(), "possible minutes:", (end - args.start).days * 1440 * 20)
    print("violations:", violations)
    for row in mismatches:
        print("mismatch:", row.symbol, row.day, row.silver_trades, row.gold_trades)
    spark.stop()
    if any(violations.values()) or mismatches:
        raise SystemExit(f"gold checks failed: {sum(violations.values())} bad bars, {len(mismatches)} mismatched days")


if __name__ == "__main__":
    main()
