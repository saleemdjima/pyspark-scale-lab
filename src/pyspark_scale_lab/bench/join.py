"""Join benchmark: silver trades against ref.symbols, broadcast hash join versus sort-merge join."""

import argparse
import time
from datetime import date, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pyspark_scale_lab.bench.partition_evolution import in_window
from pyspark_scale_lab.pipeline.ref import REF_SYMBOLS
from pyspark_scale_lab.pipeline.silver import SILVER_TRADES
from pyspark_scale_lab.session import build_spark

JOIN_HINTS = ("merge", "broadcast")
JOIN_OPERATORS = ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin")


def summarize(joined: DataFrame) -> DataFrame:
    """Per base asset: trades, notional and prices off the tick grid."""
    return joined.groupBy("base_asset").agg(
        F.count("*").alias("trades"),
        F.sum(F.col("price") * F.col("quantity")).alias("notional"),
        F.sum((F.col("price") % F.col("tick_size") != 0).cast("long")).alias("off_tick"),
    )


def enrich(trades: DataFrame, symbols: DataFrame, hint: str) -> DataFrame:
    """summarize() over trades joined to ref.symbols; `hint` picks the join strategy."""
    return summarize(trades.join(symbols.select("symbol", "base_asset", "tick_size").hint(hint), "symbol"))


def join_operator(df: DataFrame) -> str:
    """Join operator in the executed plan; read after an action, AQE has then fixed the final plan."""
    plan = df._jdf.queryExecution().executedPlan().toString()
    return next(op for op in JOIN_OPERATORS if op in plan)


def timed_collect(df: DataFrame) -> tuple[float, list[tuple[object, ...]]]:
    """Run the query once; return wall-clock seconds and the sorted result rows."""
    start = time.perf_counter()
    rows = df.collect()
    return time.perf_counter() - start, sorted(tuple(r) for r in rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Time the same join with a broadcast and a merge hint.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First day, inclusive")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="Last day, inclusive")
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    parser.add_argument("--table", default=SILVER_TRADES, help="Trades table to join")
    args = parser.parse_args()

    spark = build_spark(
        "bench-join", args.warehouse, master="local[*]" if args.catalog == "hadoop" else None, catalog=args.catalog
    )
    trades = spark.table(args.table).where(in_window(args.start, args.end + timedelta(days=1)))
    symbols = spark.table(REF_SYMBOLS)

    results: dict[str, list[tuple[object, ...]]] = {}
    # Alternate the two strategies so warm-up and cluster drift hit both equally.
    for round_no in range(args.rounds):
        for hint in JOIN_HINTS:
            query = enrich(trades, symbols, hint)
            seconds, rows = timed_collect(query)
            print(f"round={round_no} hint={hint} operator={join_operator(query)} seconds={seconds:.1f}")
            results.setdefault(hint, rows)
            if rows != results[hint]:
                raise RuntimeError(f"{hint} returned different rows between rounds")
    if results["merge"] != results["broadcast"]:
        raise RuntimeError("broadcast and merge joins disagree")
    for row in results["broadcast"]:
        print(row)
    spark.stop()


if __name__ == "__main__":
    main()
