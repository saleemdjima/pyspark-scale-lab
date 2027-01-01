import argparse
import json
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_scale_lab.features import resample_bars
from pyspark_scale_lab.ml.dataset import HORIZON, LABEL, build_features, clean_returns, is_complete, latest_snapshot_id
from pyspark_scale_lab.ml.monitor import DAILY, DRIFT
from pyspark_scale_lab.ml.predict import HISTORY, PREDICTIONS
from pyspark_scale_lab.pipeline.gold import GOLD_BARS
from pyspark_scale_lab.session import build_spark

PRICES = ["open", "high", "low", "close", "vwap"]
VOLUMES = ["volume", "buy_volume", "sell_volume"]
MODELS = ["lightgbm", "har"]


def as_doubles(df: DataFrame) -> DataFrame:
    """Decimals become Python Decimal objects in pandas: slow and large. The dashboard only plots them."""
    return df.select(*[F.col(c).cast("double").alias(c) if c in PRICES + VOLUMES else F.col(c) for c in df.columns])


def hourly_bars(bars: DataFrame) -> DataFrame:
    """Hour bars and their realized volatility, from 1-minute returns that never span a missing minute."""
    rv = (
        clean_returns(bars)
        .groupBy("symbol", F.date_trunc("hour", "minute").alias("bucket"))
        .agg(F.sqrt(F.sum(F.col("ret_1m") ** 2)).alias("rv_1h"))
    )
    hours = resample_bars(bars).join(rv, ["symbol", "bucket"]).withColumnRenamed("bucket", "hour")
    return as_doubles(hours.select("symbol", "hour", *PRICES, *VOLUMES, "trade_count", "rv_1h"))


def forecasts(bars: DataFrame, predictions: DataFrame, first: datetime, stop: datetime, version: int) -> DataFrame:
    """One row per symbol and minute with a known label: realized, persistence (rv_5m) and each model."""
    in_range = (F.col("minute") >= F.lit(first)) & (F.col("minute") < F.lit(stop))
    labels = build_features(bars).where(in_range & is_complete()).select("symbol", "minute", "rv_5m", LABEL)
    models = (
        predictions.where((F.col("model_version") == version) & in_range)
        .groupBy("symbol", "minute")
        .pivot("model", [*MODELS])  # a new list: pivot expects a wider element type than list[str]
        .agg(F.first("rv_pred"))
    )
    return labels.join(models, ["symbol", "minute"])


def write(df: DataFrame, path: str, order: list[str]) -> int:
    """One sorted file per dataset: a few MB each, read whole by the dashboard."""
    df = df.orderBy(*order).cache()
    rows = df.count()
    df.coalesce(1).write.mode("overwrite").parquet(path)
    df.unpersist()
    return rows


def extract(
    spark: SparkSession,
    tables: dict[str, str],
    output_root: str,
    start: date,
    end: date,
    version: int,
    code_rev: str,
) -> dict[str, Any]:
    """Write the extract for the scored days [start, end] and one model version; returns the manifest."""
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    snapshot = latest_snapshot_id(spark, tables["gold"])
    extract_id = f"dash_{snapshot}_{code_rev}"
    root = f"{output_root}/{extract_id}"
    first = datetime.combine(start, time(), tzinfo=UTC)
    stop = datetime.combine(end + timedelta(days=1), time(), tzinfo=UTC)

    bars = spark.read.option("snapshot-id", snapshot).table(tables["gold"])
    around = bars.where(
        (F.col("minute") >= F.lit(first - HISTORY)) & (F.col("minute") < F.lit(stop + timedelta(minutes=HORIZON)))
    )
    month = as_doubles(
        bars.where((F.col("minute") >= F.lit(first)) & (F.col("minute") < F.lit(stop))).select(
            "symbol", "minute", *PRICES, *VOLUMES, "trade_count"
        )
    )
    period = (F.col("day") >= F.lit(start)) & (F.col("day") <= F.lit(end)) & (F.col("model_version") == version)

    rows = {
        "bars_1h": write(hourly_bars(bars), f"{root}/bars_1h", ["symbol", "hour"]),
        "bars_1m": write(month, f"{root}/bars_1m", ["symbol", "minute"]),
        "forecasts": write(
            forecasts(around, spark.table(tables["predictions"]), first, stop, version),
            f"{root}/forecasts",
            ["symbol", "minute"],
        ),
        "model_daily": write(
            spark.table(tables["daily"]).where(period).drop("model_version", "code_rev"),
            f"{root}/model_daily",
            ["day", "model"],
        ),
        "feature_drift": write(
            spark.table(tables["drift"]).where(period).drop("model_version", "code_rev"),
            f"{root}/feature_drift",
            ["day", "feature"],
        ),
    }
    manifest = {
        "extract_id": extract_id,
        "gold_snapshot_id": snapshot,
        "code_rev": code_rev,
        "model_version": version,
        "start": str(start),
        "end": str(end),
        "rows": rows,
    }
    spark.createDataFrame([(json.dumps(manifest),)], "value string").coalesce(1).write.mode("overwrite").text(
        f"{root}/manifest"
    )
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Small Parquet extract for the public dashboard.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    parser.add_argument("--output-root", required=True, help="e.g. s3://<bucket>/dashboard")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First scored day, inclusive")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="Last scored day, inclusive")
    parser.add_argument("--model-version", required=True, type=int)
    args = parser.parse_args()

    local = args.catalog == "hadoop"
    spark = build_spark(
        "dashboard-extract",
        args.warehouse,
        master="local[*]" if local else None,
        extra_conf={"spark.driver.memory": "6g"} if local else None,
        catalog=args.catalog,
    )
    code_rev = spark.conf.get("spark.lab.code_rev") or "local"
    tables = {"gold": GOLD_BARS, "predictions": PREDICTIONS, "daily": DAILY, "drift": DRIFT}
    manifest = extract(spark, tables, args.output_root, args.start, args.end, args.model_version, code_rev)
    print(json.dumps(manifest))
    spark.stop()


if __name__ == "__main__":
    main()
