"""Monitoring of a published model: daily feature drift (PSI) and daily skill, once the labels are known."""

import argparse
import json
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_scale_lab.ml.dataset import (
    FEATURE_COLUMNS,
    HORIZON,
    LABEL,
    build_features,
    has_features,
    is_complete,
    latest_snapshot_id,
)
from pyspark_scale_lab.ml.predict import HISTORY, PREDICTIONS, model_version, read_json
from pyspark_scale_lab.ml.train import EPS, REFERENCE_ARTIFACT
from pyspark_scale_lab.pipeline.gold import GOLD_BARS
from pyspark_scale_lab.session import build_spark

DRIFT = "lab.gold.feature_drift"
DAILY = "lab.gold.model_daily"
PSI_ALERT = 0.2
# An empty bin would make PSI infinite: shares are floored.
PSI_FLOOR = 1e-4
# Retrain when LightGBM loses to persistence on this many consecutive days.
NEGATIVE_DAYS = 2


def create_tables(spark: SparkSession) -> None:
    """Small daily tables, partitioned by version and day.

    A rerun replaces its days with an overwrite by filter, which Iceberg applies by dropping whole files:
    with one partition per day, no file mixes days inside and outside the rerun.
    """
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DRIFT} (
            day DATE, feature STRING, psi DOUBLE, n_rows BIGINT, model_version INT, code_rev STRING
        ) USING iceberg PARTITIONED BY (model_version, day) TBLPROPERTIES ('format-version' = '2')
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DAILY} (
            day DATE, model STRING, median_skill DOUBLE, symbols_beating INT, qlike DOUBLE, n_rows BIGINT,
            model_version INT, code_rev STRING
        ) USING iceberg PARTITIONED BY (model_version, day) TBLPROPERTIES ('format-version' = '2')
    """)


def bin_index(column: Column, edges: list[float]) -> Column:
    """Number of edges at or below the value: the bin numpy.searchsorted(side="right") gives at training."""
    return sum(((column >= e).cast("int") for e in edges), F.lit(0))


def daily_psi(features: DataFrame, reference: dict[str, dict[str, list[float]]]) -> DataFrame:
    """PSI of each feature and day against its training distribution: sum of (a - e) * ln(a / e) over bins."""
    spark = features.sparkSession
    binned = features.select(
        F.to_date("minute").alias("day"),
        F.explode(
            F.array(
                *[
                    F.struct(F.lit(name).alias("feature"), bin_index(F.col(name), ref["edges"]).alias("bin"))
                    for name, ref in reference.items()
                ]
            )
        ).alias("b"),
    ).select("day", "b.feature", "b.bin")
    counts = binned.groupBy("day", "feature", "bin").count()
    totals = binned.groupBy("day", "feature").agg(F.count("*").alias("n_rows"))
    expected = spark.createDataFrame(
        [(name, i, e) for name, ref in reference.items() for i, e in enumerate(ref["expected"])],
        "feature string, bin int, expected double",
    )
    # Every bin of every day, empty ones included: a bin that empties is drift too.
    grid = totals.join(expected, "feature").join(counts, ["day", "feature", "bin"], "left")
    actual = F.greatest(F.coalesce(F.col("count"), F.lit(0)) / F.col("n_rows"), F.lit(PSI_FLOOR))
    share = F.greatest(F.col("expected"), F.lit(PSI_FLOOR))
    return grid.groupBy("day", "feature", "n_rows").agg(F.sum((actual - share) * F.log(actual / share)).alias("psi"))


def daily_skill(predictions: DataFrame, labels: DataFrame) -> DataFrame:
    """The training metrics, per day: median skill over symbols, symbols beating persistence, mean QLIKE."""
    joined = predictions.join(labels, ["symbol", "minute"])
    ratio = ((F.col(LABEL) + EPS) / (F.col("rv_pred") + EPS)) ** 2
    per_symbol = joined.groupBy(F.to_date("minute").alias("day"), "model", "symbol").agg(
        F.avg(F.abs(F.col("rv_pred") - F.col(LABEL))).alias("mae_model"),
        F.avg(F.abs(F.col("rv_5m") - F.col(LABEL))).alias("mae_baseline"),
        F.avg(ratio - F.log(ratio) - 1).alias("qlike"),
        F.count("*").alias("n_rows"),
    )
    skill = 1 - F.col("mae_model") / F.col("mae_baseline")
    return per_symbol.groupBy("day", "model").agg(
        F.median(skill).alias("median_skill"),
        F.sum((skill > 0).cast("int")).alias("symbols_beating"),
        F.avg("qlike").alias("qlike"),
        F.sum("n_rows").alias("n_rows"),
    )


def retrain_needed(days: list[tuple[date, float]]) -> bool:
    """NEGATIVE_DAYS calendar days in a row with a negative median skill."""
    run, previous = 0, None
    for day, skill in sorted(days):
        consecutive = previous is not None and day - previous == timedelta(days=1)
        run = (run + 1 if consecutive else 1) if skill < 0 else 0
        if run >= NEGATIVE_DAYS:
            return True
        previous = day
    return False


def monitor(
    spark: SparkSession, source: str, predictions: str, model_root: str, start: date, end: date, code_rev: str
) -> dict[str, Any]:
    """Write drift and daily skill for the days [start, end] and this model version; returns the status."""
    version = model_version(model_root)
    snapshot = latest_snapshot_id(spark, source)
    first = datetime.combine(start, time(), tzinfo=UTC)
    stop = datetime.combine(end + timedelta(days=1), time(), tzinfo=UTC)

    # History for the first features, and HORIZON minutes after the period for the last labels.
    bars = spark.read.option("snapshot-id", snapshot).table(source)
    bars = bars.where(
        (F.col("minute") >= F.lit(first - HISTORY)) & (F.col("minute") < F.lit(stop + timedelta(minutes=HORIZON)))
    )
    in_range = (F.col("minute") >= F.lit(first)) & (F.col("minute") < F.lit(stop))
    features = build_features(bars).where(in_range & has_features()).cache()
    labels = features.where(is_complete()).select("symbol", "minute", "rv_5m", LABEL)
    scored = spark.table(predictions).where((F.col("model_version") == version) & in_range)

    reference = read_json(spark, f"{model_root}/{REFERENCE_ARTIFACT}")
    drift = daily_psi(features.select("minute", *FEATURE_COLUMNS), reference)
    daily = daily_skill(scored, labels)

    tag = [F.lit(version).alias("model_version"), F.lit(code_rev).alias("code_rev")]
    # Replace exactly these days of this version, so a rerun is idempotent.
    period = (F.col("day") >= F.lit(start)) & (F.col("day") <= F.lit(end)) & (F.col("model_version") == version)
    create_tables(spark)
    drift.select("day", "feature", "psi", "n_rows", *tag).writeTo(DRIFT).overwrite(period)
    daily.select("day", "model", "median_skill", "symbols_beating", "qlike", "n_rows", *tag).writeTo(DAILY).overwrite(
        period
    )
    features.unpersist()

    lightgbm = [
        (r["day"], r["median_skill"])
        for r in spark.table(DAILY).where(period & (F.col("model") == "lightgbm")).collect()
    ]
    alerts = spark.table(DRIFT).where(period & (F.col("psi") > PSI_ALERT)).groupBy("feature").count().collect()
    return {
        "model_version": version,
        "start": str(start),
        "end": str(end),
        "gold_snapshot_id": snapshot,
        "retrain_needed": retrain_needed(lightgbm),
        "days_negative_skill": sum(1 for _, skill in lightgbm if skill < 0),
        "drift_alert_days": {r["feature"]: r["count"] for r in alerts},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Daily drift and skill of a published model version.")
    parser.add_argument("--warehouse", required=True, help="Iceberg warehouse URI")
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    parser.add_argument("--model-root", required=True, help="e.g. s3://<bucket>/ml/models/volatility-5m/v1")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First day, inclusive")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="Last day, inclusive")
    parser.add_argument("--status-uri", required=True, help="where the status JSON goes, read by the DAG")
    args = parser.parse_args()

    local = args.catalog == "hadoop"
    spark = build_spark(
        "ml-monitor",
        args.warehouse,
        master="local[*]" if local else None,
        extra_conf={"spark.driver.memory": "6g"} if local else None,
        catalog=args.catalog,
    )
    code_rev = spark.conf.get("spark.lab.code_rev") or "local"
    root = args.model_root.rstrip("/")
    status = monitor(spark, GOLD_BARS, PREDICTIONS, root, args.start, args.end, code_rev)
    spark.createDataFrame([(json.dumps(status),)], "value string").coalesce(1).write.mode("overwrite").text(
        args.status_uri
    )
    print(json.dumps(status))
    spark.stop()


if __name__ == "__main__":
    main()
