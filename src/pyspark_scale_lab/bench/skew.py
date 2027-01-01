"""Benchmark: a join skewed by symbol (BTC ~19 % of trades), plain vs AQE skew join vs manual salting."""

import argparse
from collections.abc import Callable
from datetime import date, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pyspark_scale_lab.bench.join import enrich, join_operator, summarize, timed_collect
from pyspark_scale_lab.bench.partition_evolution import in_window
from pyspark_scale_lab.bench.shuffle import apply_settings
from pyspark_scale_lab.pipeline.ref import REF_SYMBOLS
from pyspark_scale_lab.pipeline.silver import SILVER_TRADES
from pyspark_scale_lab.session import build_spark

AQE_OFF = {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "200"}
AQE_SKEW = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.shuffle.partitions": "200",
}


def enrich_salted(trades: DataFrame, symbols: DataFrame, salts: int) -> DataFrame:
    """enrich() with a salted sort-merge join: each symbol's trades are spread over `salts` join keys."""
    # Salt from trade_id, not rand(): a retried task must send every row to the same partition again.
    salted_trades = trades.withColumn("salt", F.pmod(F.col("trade_id"), F.lit(salts)).cast("int"))
    # One copy of each symbol per salt, so every (symbol, salt) key finds its match.
    salted_symbols = symbols.select("symbol", "base_asset", "tick_size").withColumn(
        "salt", F.explode(F.sequence(F.lit(0), F.lit(salts - 1)))
    )
    return summarize(salted_trades.join(salted_symbols.hint("merge"), ["symbol", "salt"]))


def main() -> None:
    parser = argparse.ArgumentParser(description="Time a skewed join: plain, AQE skew join, salted.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First day, inclusive")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="Last day, inclusive")
    parser.add_argument("--salts", type=int, default=32)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    args = parser.parse_args()
    salts: int = args.salts

    spark = build_spark(
        "bench-skew", args.warehouse, master="local[*]" if args.catalog == "hadoop" else None, catalog=args.catalog
    )
    trades = spark.table(SILVER_TRADES).where(in_window(args.start, args.end + timedelta(days=1)))
    symbols = spark.table(REF_SYMBOLS)
    variants: dict[str, tuple[dict[str, str], Callable[[], DataFrame]]] = {
        "plain": (AQE_OFF, lambda: enrich(trades, symbols, "merge")),
        "aqe-skew": (AQE_SKEW, lambda: enrich(trades, symbols, "merge")),
        "salted": (AQE_OFF, lambda: enrich_salted(trades, symbols, salts)),
    }

    results: dict[str, list[tuple[object, ...]]] = {}
    # Alternate the variants so warm-up and cluster drift hit all of them equally.
    for round_no in range(args.rounds):
        for name, (confs, build) in variants.items():
            apply_settings(spark, confs)
            # Label the Spark jobs so the event log maps each stage to its variant.
            spark.sparkContext.setJobDescription(f"{name} round={round_no}")
            query = build()
            seconds, rows = timed_collect(query)
            print(f"round={round_no} variant={name} operator={join_operator(query)} seconds={seconds:.1f}")
            results.setdefault(name, rows)
            if rows != results[name]:
                raise RuntimeError(f"{name} returned different rows between rounds")
    first = next(iter(results.values()))
    if any(rows != first for rows in results.values()):
        raise RuntimeError("variants disagree")
    spark.stop()


if __name__ == "__main__":
    main()
