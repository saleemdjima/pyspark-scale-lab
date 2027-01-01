"""Training set for the 5-minute volatility forecast, built from gold bars at a pinned snapshot."""

import argparse
import json
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_scale_lab.features import (
    add_gaps,
    add_imbalance,
    add_realized_vol,
    add_returns,
    add_trade_intensity,
    by_symbol,
    trailing_minutes,
)
from pyspark_scale_lab.pipeline.gold import GOLD_BARS
from pyspark_scale_lab.session import build_spark

HORIZON = 5
FEATURE_COLUMNS = [
    "rv_5m",
    "rv_15m",
    "rv_60m",
    "ret_1m",
    "abs_ret_1m",
    "imbalance_5m",
    "trades_per_min_5m",
    "avg_trade_size_5m",
    "volume_ratio_5m_60m",
    "range_5m",
    "minute_of_day",
    "day_of_week",
    "symbol",
]
LABEL = "rv_next_5m"
OUTPUT_COLUMNS = ["minute", *FEATURE_COLUMNS, LABEL]


def clean_returns(bars: DataFrame) -> DataFrame:
    """1-minute return, null when the previous minute has no bar: lag would span the gap."""
    with_gaps = add_gaps(add_returns(bars))
    return with_gaps.withColumn("ret_1m", F.when(F.col("missing_before") > 0, None).otherwise(F.col("ret_1m"))).drop(
        "missing_before", "missing_after"
    )  # missing_after looks ahead: never a feature


def add_volume_ratio(bars: DataFrame, short: int = 5, long: int = 60) -> DataFrame:
    """Volume of the last `short` minutes over the average `short`-minute volume of the last `long`."""
    recent = F.sum(F.col("volume").cast("double")).over(trailing_minutes(short))
    baseline = F.sum(F.col("volume").cast("double")).over(trailing_minutes(long)) / (long / short)
    return bars.withColumn(f"volume_ratio_{short}m_{long}m", recent / baseline)


def add_range(bars: DataFrame, minutes: int = 5) -> DataFrame:
    """High-low range of the last n minutes, relative to the current close."""
    w = trailing_minutes(minutes)
    spread = F.max(F.col("high").cast("double")).over(w) - F.min(F.col("low").cast("double")).over(w)
    return bars.withColumn(f"range_{minutes}m", spread / F.col("close").cast("double"))


def add_calendar(bars: DataFrame) -> DataFrame:
    """Minute of the day and day of the week (Monday = 0), in the session time zone (UTC)."""
    return bars.withColumn("minute_of_day", F.hour("minute") * 60 + F.minute("minute")).withColumn(
        "day_of_week", F.weekday("minute")
    )


def add_label(bars: DataFrame, horizon: int = HORIZON) -> DataFrame:
    """Realized volatility of the next `horizon` minutes, and how many of their returns exist."""
    future = by_symbol().rangeBetween(60, horizon * 60)
    return bars.withColumn(LABEL, F.sqrt(F.sum(F.col("ret_1m") ** 2).over(future))).withColumn(
        "n_future_returns", F.count("ret_1m").over(future)
    )


def build_features(bars: DataFrame) -> DataFrame:
    """All features and the label, before any row is dropped. Returns must be cleaned first."""
    df = clean_returns(bars)
    for minutes in (5, 15, 60):
        df = add_realized_vol(df, minutes)
    df = df.withColumn("abs_ret_1m", F.abs("ret_1m"))
    df = add_trade_intensity(add_imbalance(df))
    df = add_calendar(add_range(add_volume_ratio(df)))
    return add_label(df)


def has_features() -> Column:
    """A bar at t-1, so the return at t exists; every other feature exists as soon as it does."""
    return F.col("ret_1m").isNotNull()


def is_complete() -> Column:
    """Features at t, and bars at t+1..t+5 for all five future returns: training rows only."""
    return has_features() & (F.col("n_future_returns") == HORIZON)


def keep_complete(df: DataFrame) -> DataFrame:
    """Drop incomplete rows and keep the output columns, plus `month` when present."""
    extra = ["month"] if "month" in df.columns else []
    return df.where(is_complete()).select(*OUTPUT_COLUMNS, *extra)


def latest_snapshot_id(spark: SparkSession, table: str) -> int:
    """Current snapshot of an Iceberg table. history, not snapshots: a rollback leaves newer snapshots behind."""
    row = (
        spark.table(f"{table}.history")
        .where(F.col("is_current_ancestor"))
        .orderBy(F.desc("made_current_at"))
        .select("snapshot_id")
        .first()
    )
    if row is None:
        raise ValueError(f"{table} has no snapshot")
    return int(row["snapshot_id"])


def dataset_id(snapshot_id: int, code_rev: str) -> str:
    """Same gold snapshot and same code give the same id, so a rerun rewrites the same folder."""
    return f"rv5m_{snapshot_id}_{code_rev}"


def build_dataset(spark: SparkSession, source: str, output_root: str, code_rev: str) -> dict[str, Any]:
    """Read gold at its current snapshot, write the dataset and its manifest, return the manifest."""
    snapshot = latest_snapshot_id(spark, source)
    ds_id = dataset_id(snapshot, code_rev)
    bars = spark.read.option("snapshot-id", snapshot).table(source)

    # Persisted: read once for the row counts, once for the write.
    features = build_features(bars).withColumn("month", F.date_format("minute", "yyyy-MM"))
    features = features.persist(StorageLevel.MEMORY_AND_DISK)

    counts = (
        features.groupBy("month")
        .agg(F.sum(is_complete().cast("long")).alias("kept"), F.count("*").alias("total"))
        .orderBy("month")
        .collect()
    )
    keep_complete(features).write.mode("overwrite").partitionBy("month").parquet(f"{output_root}/{ds_id}/data")
    features.unpersist()

    manifest = {
        "dataset_id": ds_id,
        "gold_table": source,
        "gold_snapshot_id": snapshot,
        "code_rev": code_rev,
        "horizon_minutes": HORIZON,
        "features": FEATURE_COLUMNS,
        "label": LABEL,
        "rows_kept": sum(r["kept"] for r in counts),
        "rows_dropped": sum(r["total"] - r["kept"] for r in counts),
        "by_month": {r["month"]: {"kept": r["kept"], "dropped": r["total"] - r["kept"]} for r in counts},
    }

    spark.createDataFrame([(json.dumps(manifest),)], "value string").coalesce(1).write.mode("overwrite").text(
        f"{output_root}/{ds_id}/manifest"
    )
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the 5-minute volatility training set from gold bars.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    parser.add_argument("--output-root", required=True, help="e.g. s3://<bucket>/ml/datasets")
    args = parser.parse_args()

    local = args.catalog == "hadoop"
    spark = build_spark(
        "ml-dataset",
        args.warehouse,
        master="local[*]" if local else None,
        extra_conf={"spark.driver.memory": "6g"} if local else None,
        catalog=args.catalog,
    )
    code_rev = spark.conf.get("spark.lab.code_rev") or "local"
    print(json.dumps(build_dataset(spark, GOLD_BARS, args.output_root.rstrip("/"), code_rev), indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
