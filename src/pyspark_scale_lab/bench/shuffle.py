"""Benchmark: one wide shuffle (trade de-duplication) under several shuffle-partition settings."""

import argparse
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession

from pyspark_scale_lab.bench.join import timed_collect
from pyspark_scale_lab.bench.partition_evolution import in_window
from pyspark_scale_lab.pipeline.silver import SILVER_TRADES
from pyspark_scale_lab.session import build_spark

# Setting -> SQL confs; all are runtime confs, so one job (same executors) runs every setting.
SETTINGS = {
    "static-16": {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "16"},
    "static-200": {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "200"},
    "static-2000": {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "2000"},
    "aqe-200": {"spark.sql.adaptive.enabled": "true", "spark.sql.shuffle.partitions": "200"},
    "aqe-2000": {"spark.sql.adaptive.enabled": "true", "spark.sql.shuffle.partitions": "2000"},
    "static-37": {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "37"},
    "static-72": {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "72"},
}


def dedup_counts(trades: DataFrame) -> DataFrame:
    """Rows per symbol after de-duplicating on the trade key; a near-unique key defeats map-side combine."""
    return trades.dropDuplicates(["symbol", "trade_id"]).groupBy("symbol").count()


def apply_settings(spark: SparkSession, confs: dict[str, str]) -> None:
    for key, value in confs.items():
        spark.conf.set(key, value)


def main() -> None:
    parser = argparse.ArgumentParser(description="Time the same shuffle under several partition settings.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First day, inclusive")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="Last day, inclusive")
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    parser.add_argument("--settings", nargs="+", choices=list(SETTINGS), default=list(SETTINGS))
    args = parser.parse_args()

    spark = build_spark(
        "bench-shuffle", args.warehouse, master="local[*]" if args.catalog == "hadoop" else None, catalog=args.catalog
    )
    trades = spark.table(SILVER_TRADES).where(in_window(args.start, args.end + timedelta(days=1)))

    results: dict[str, list[tuple[object, ...]]] = {}
    # Alternate the settings so warm-up and cluster drift hit all of them equally.
    for round_no in range(args.rounds):
        for name in args.settings:
            confs = SETTINGS[name]
            apply_settings(spark, confs)
            # Label the Spark jobs so the event log maps each stage to its setting.
            spark.sparkContext.setJobDescription(f"{name} round={round_no}")
            seconds, rows = timed_collect(dedup_counts(trades))
            print(f"round={round_no} setting={name} seconds={seconds:.1f}")
            results.setdefault(name, rows)
            if rows != results[name]:
                raise RuntimeError(f"{name} returned different rows between rounds")
    first = next(iter(results.values()))
    if any(rows != first for rows in results.values()):
        raise RuntimeError("settings disagree")
    for row in first:
        print(row)
    spark.stop()


if __name__ == "__main__":
    main()
