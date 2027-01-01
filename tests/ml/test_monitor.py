import json
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import pyspark_scale_lab.ml.train as ml_train
from pyspark_scale_lab.ml.dataset import FEATURE_COLUMNS, LABEL
from pyspark_scale_lab.ml.monitor import DAILY, DRIFT, bin_index, daily_psi, daily_skill, monitor, retrain_needed
from pyspark_scale_lab.ml.predict import features_to_score
from tests.ml.test_predict import DAY, gold_table
from tests.ml.test_train import synthetic


def one_day() -> pd.DataFrame:
    """Synthetic rows moved onto 2025-01-01, one distinct minute per row and symbol."""
    df = synthetic().groupby("symbol", observed=True).head(1000).copy()
    # Aware timestamps: naive ones would be read in the local time zone and split over two UTC days.
    df["minute"] = pd.Timestamp(DAY) + pd.to_timedelta(df.groupby("symbol", observed=True).cumcount(), "min")
    df["symbol"] = df["symbol"].astype(str)
    return df.drop(columns="month").reset_index(drop=True)


def test_bins_match_numpy_searchsorted(spark: SparkSession) -> None:
    edges = [1.0, 2.0, 2.5]
    values = [0.5, 1.0, 1.5, 2.0, 2.4, 2.5, 9.0]
    df = spark.createDataFrame([(v,) for v in values], "x double")

    got = [r["b"] for r in df.select(bin_index(F.col("x"), edges).alias("b")).collect()]

    assert got == np.searchsorted(edges, values, side="right").tolist()


def test_psi_is_zero_on_the_training_distribution_and_flags_a_shift(spark: SparkSession) -> None:
    train = one_day()
    reference = ml_train.feature_reference(train)
    shifted = train.assign(rv_5m=train["rv_5m"] * 3)

    same = {r["feature"]: r["psi"] for r in daily_psi(spark.createDataFrame(train), reference).collect()}
    drifted = {r["feature"]: r["psi"] for r in daily_psi(spark.createDataFrame(shifted), reference).collect()}

    assert set(same) == set(ml_train.DRIFT_FEATURES)
    assert max(same.values()) == pytest.approx(0, abs=1e-12)
    assert drifted["rv_5m"] > 0.2
    assert drifted["rv_15m"] == pytest.approx(0, abs=1e-12)


def test_daily_skill_equals_the_training_metrics(spark: SparkSession) -> None:
    df = one_day()
    pred = 0.6 * df["rv_5m"].to_numpy()
    predictions = spark.createDataFrame(df[["symbol", "minute"]].assign(model="lightgbm", rv_pred=pred))
    labels = spark.createDataFrame(df[["symbol", "minute", "rv_5m", LABEL]])

    row = daily_skill(predictions, labels).collect()[0]
    expected = ml_train.summary(ml_train.score(df, pred))

    assert row["median_skill"] == pytest.approx(expected["median_skill"], rel=1e-12)
    assert row["symbols_beating"] == expected["symbols_beating"]
    assert row["qlike"] == pytest.approx(expected["qlike"], rel=1e-12)
    assert row["n_rows"] == len(df)


def test_retrain_needs_consecutive_negative_days() -> None:
    d = date(2025, 12, 1)
    assert retrain_needed([(d, -0.1), (d + timedelta(days=1), -0.2)])
    assert not retrain_needed([(d, -0.1), (d + timedelta(days=1), 0.1), (d + timedelta(days=2), -0.1)])
    assert not retrain_needed([(d, -0.1), (d + timedelta(days=2), -0.1)])  # a missing day breaks the run


def test_monitor_writes_drift_and_skill_and_a_rerun_replaces_them(spark: SparkSession, tmp_path: Path) -> None:
    source = gold_table(spark, "bars_monitor_test", list(range(240)))
    features = features_to_score(spark.table(source), DAY, DAY + timedelta(days=1))
    predictions = "lab.gold.predictions_monitor_test"
    scored = features.select(
        "symbol", "minute", F.explode(F.array(F.lit("lightgbm"), F.lit("har"))).alias("model"), "rv_5m"
    ).select("symbol", "minute", "model", F.lit(4).alias("model_version"), (F.col("rv_5m") * 0.9).alias("rv_pred"))
    scored.writeTo(predictions).createOrReplace()
    root = tmp_path / "volatility-5m" / "v4"
    root.mkdir(parents=True)
    reference = ml_train.feature_reference(features.select(*FEATURE_COLUMNS).toPandas())
    (root / ml_train.REFERENCE_ARTIFACT).write_text(json.dumps(reference))

    for _ in range(2):
        status = monitor(spark, source, predictions, str(root), date(2025, 1, 1), date(2025, 1, 1), "abc1234")

    daily = spark.table(DAILY).where(F.col("model_version") == 4).collect()
    drift = spark.table(DRIFT).where(F.col("model_version") == 4).collect()
    assert sorted(r["model"] for r in daily) == ["har", "lightgbm"]
    assert len(drift) == len(ml_train.DRIFT_FEATURES)
    assert max(r["psi"] for r in drift) == pytest.approx(0, abs=1e-12)  # the reference is this very day
    assert status["retrain_needed"] is False
    assert status["drift_alert_days"] == {}


def test_rerunning_part_of_a_period_replaces_only_those_days(spark: SparkSession, tmp_path: Path) -> None:
    # The EMR failure of 2027-01-01: a month monitored at once, then one of its days rerun alone.
    source = gold_table(spark, "bars_monitor_rerun_test", [*range(240), *range(1440, 1680)])
    features = features_to_score(spark.table(source), DAY, DAY + timedelta(days=2))
    predictions = "lab.gold.predictions_monitor_rerun_test"
    features.select(
        "symbol", "minute", F.explode(F.array(F.lit("lightgbm"), F.lit("har"))).alias("model"), "rv_5m"
    ).select(
        "symbol", "minute", "model", F.lit(5).alias("model_version"), (F.col("rv_5m") * 0.9).alias("rv_pred")
    ).writeTo(predictions).createOrReplace()
    root = tmp_path / "volatility-5m" / "v5"
    root.mkdir(parents=True)
    reference = ml_train.feature_reference(features.select(*FEATURE_COLUMNS).toPandas())
    (root / ml_train.REFERENCE_ARTIFACT).write_text(json.dumps(reference))

    monitor(spark, source, predictions, str(root), date(2025, 1, 1), date(2025, 1, 2), "abc1234")
    monitor(spark, source, predictions, str(root), date(2025, 1, 2), date(2025, 1, 2), "def5678")

    daily = spark.table(DAILY).where(F.col("model_version") == 5)
    rows = sorted((str(r["day"]), r["model"], r["code_rev"]) for r in daily.collect())
    assert rows == [
        ("2025-01-01", "har", "abc1234"),
        ("2025-01-01", "lightgbm", "abc1234"),
        ("2025-01-02", "har", "def5678"),
        ("2025-01-02", "lightgbm", "def5678"),
    ]
    drift_days = spark.table(DRIFT).where(F.col("model_version") == 5).groupBy("day").count().collect()
    assert {str(r["day"]): r["count"] for r in drift_days} == {
        "2025-01-01": len(ml_train.DRIFT_FEATURES),
        "2025-01-02": len(ml_train.DRIFT_FEATURES),
    }
