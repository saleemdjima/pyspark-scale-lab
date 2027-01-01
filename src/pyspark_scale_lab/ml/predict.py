"""Batch scoring: LightGBM and HAR forecasts for every minute that has features, in lab.gold.predictions."""

import argparse
import json
import re
from datetime import UTC, date, datetime, time, timedelta
from typing import Any, cast

import mlflow.pyfunc
import numpy as np
import pandas as pd
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.pandas.functions import pandas_udf

from pyspark_scale_lab.ml.dataset import FEATURE_COLUMNS, build_features, has_features, latest_snapshot_id
from pyspark_scale_lab.ml.train import HAR_ARTIFACT, HAR_FEATURES, predict_har
from pyspark_scale_lab.pipeline.gold import GOLD_BARS
from pyspark_scale_lab.session import build_spark

PREDICTIONS = "lab.gold.predictions"
# The longest features (rv_60m, volume_ratio_5m_60m) look back 60 minutes.
HISTORY = timedelta(minutes=60)


def create_predictions_table(spark: SparkSession, table: str) -> None:
    """One row per symbol, minute and model; a new model version never overwrites an older one."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            symbol STRING,
            minute TIMESTAMP,
            model STRING,
            model_version INT,
            rv_pred DOUBLE,
            gold_snapshot_id BIGINT,
            code_rev STRING
        )
        USING iceberg
        PARTITIONED BY (model_version, days(minute))
        TBLPROPERTIES ('format-version' = '2')
    """)


def model_version(model_root: str) -> int:
    """The version is the folder name written by publish_model.sh, e.g. .../volatility-5m/v1."""
    match = re.search(r"/v(\d+)/?$", model_root)
    if match is None:
        raise ValueError(f"{model_root} does not end with /v<version>")
    return int(match.group(1))


def read_json(spark: SparkSession, uri: str) -> Any:
    """A small JSON file on S3 or local disk, read through Spark so no other client is needed."""
    return json.loads("".join(r.value for r in spark.read.text(uri, wholetext=True).collect()))


def load_har(spark: SparkSession, model_root: str) -> list[float]:
    """HAR coefficients published next to the model, from the same training run."""
    har = read_json(spark, f"{model_root}/{HAR_ARTIFACT}")
    if har["features"] != HAR_FEATURES:
        raise ValueError(f"HAR was fitted on {har['features']}, not {HAR_FEATURES}")
    return [float(c) for c in har["coef"]]


def bars_to_score(spark: SparkSession, source: str, snapshot: int, start: datetime, end: datetime) -> DataFrame:
    """Gold bars of [start, end), plus the history the first minutes need."""
    bars = spark.read.option("snapshot-id", snapshot).table(source)
    return bars.where((F.col("minute") >= F.lit(start - HISTORY)) & (F.col("minute") < F.lit(end)))


def features_to_score(bars: DataFrame, start: datetime, end: datetime) -> DataFrame:
    """Every minute of [start, end) with features. No condition on the future: it is unknown when scoring."""
    in_range = (F.col("minute") >= F.lit(start)) & (F.col("minute") < F.lit(end))
    return build_features(bars).where(in_range & has_features()).select("minute", *FEATURE_COLUMNS)


def har_udf(coef: list[float]) -> Column:
    """HAR with the training code itself (predict_har), so batch and training cannot drift apart."""

    # The pandas_udf stubs only type the functionType form; the runtime takes the type hints.
    @pandas_udf("double")  # type: ignore[call-overload, untyped-decorator]
    def har(features: pd.DataFrame) -> pd.Series:
        return pd.Series(predict_har(np.asarray(coef), features))

    return cast(Column, har(F.struct(*HAR_FEATURES)))


def score(spark: SparkSession, features: DataFrame, model_root: str) -> DataFrame:
    """Both forecasts of each minute, one row per model."""
    lgbm = mlflow.pyfunc.spark_udf(spark, f"{model_root}/model", result_type="double", env_manager="local")
    wide = features.select(
        "symbol",
        "minute",
        lgbm(F.struct(*FEATURE_COLUMNS)).alias("lightgbm"),
        har_udf(load_har(spark, model_root)).alias("har"),
    )
    return wide.select("symbol", "minute", F.expr("stack(2, 'lightgbm', lightgbm, 'har', har) AS (model, rv_pred)"))


def predict(
    spark: SparkSession, source: str, target: str, model_root: str, start: date, end: date, code_rev: str
) -> int:
    """Score the days [start, end] and replace their partitions for this model version; returns the gold snapshot."""
    snapshot = latest_snapshot_id(spark, source)
    # Aware datetimes: Spark reads a naive one in the Python process time zone, not the session's UTC.
    first = datetime.combine(start, time(), tzinfo=UTC)
    stop = datetime.combine(end + timedelta(days=1), time(), tzinfo=UTC)
    features = features_to_score(bars_to_score(spark, source, snapshot, first, stop), first, stop)
    predictions = score(spark, features, model_root).select(
        "symbol",
        "minute",
        "model",
        F.lit(model_version(model_root)).alias("model_version"),
        "rv_pred",
        F.lit(snapshot).cast("bigint").alias("gold_snapshot_id"),
        F.lit(code_rev).alias("code_rev"),
    )
    create_predictions_table(spark, target)
    predictions.writeTo(target).overwritePartitions()
    return snapshot


def main() -> None:
    parser = argparse.ArgumentParser(description="Score gold bars with a published model version.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    parser.add_argument("--model-root", required=True, help="e.g. s3://<bucket>/ml/models/volatility-5m/v1")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First day, inclusive")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="Last day, inclusive")
    args = parser.parse_args()

    local = args.catalog == "hadoop"
    spark = build_spark(
        "ml-predict",
        args.warehouse,
        master="local[*]" if local else None,
        extra_conf={"spark.driver.memory": "6g"} if local else None,
        catalog=args.catalog,
    )
    code_rev = spark.conf.get("spark.lab.code_rev") or "local"
    root = args.model_root.rstrip("/")
    snapshot = predict(spark, GOLD_BARS, PREDICTIONS, root, args.start, args.end, code_rev)
    print(
        json.dumps({"model_root": root, "start": str(args.start), "end": str(args.end), "gold_snapshot_id": snapshot})
    )
    spark.stop()


if __name__ == "__main__":
    main()
