import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import lightgbm as lgb
import mlflow
import numpy as np
import pandas as pd
import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import pyspark_scale_lab.ml.train as ml_train
from pyspark_scale_lab.job import build_bars
from pyspark_scale_lab.ml.dataset import FEATURE_COLUMNS, build_features
from pyspark_scale_lab.ml.predict import (
    HISTORY,
    bars_to_score,
    features_to_score,
    har_udf,
    model_version,
    predict,
)
from pyspark_scale_lab.pipeline.gold import create_bars_table
from tests.factories import DAY_START_US, SECOND_US, make_trades
from tests.ml.test_train import synthetic

DAY = datetime(2025, 1, 1, tzinfo=UTC)
MINUTE_US = 60 * SECOND_US


def bars(spark: SparkSession, minutes: list[int]) -> DataFrame:
    """One BTCUSDT trade per listed minute of 2025-01-01, with a price that moves every minute."""
    rows = [
        ("BTCUSDT", i, DAY_START_US + m * MINUTE_US, f"{100 + (m * 7) % 13}", f"{1 + m % 3}")
        for i, m in enumerate(minutes)
    ]
    return build_bars(make_trades(spark, rows)).drop("trade_date")


def gold_table(spark: SparkSession, name: str, minutes: list[int]) -> str:
    table = f"lab.gold.{name}"
    create_bars_table(spark, table)
    bars(spark, minutes).writeTo(table).overwritePartitions()
    return table


@pytest.fixture(scope="module")
def model_root(tmp_path_factory: pytest.TempPathFactory) -> str:
    """A published version 3: a small LightGBM as a pyfunc, and HAR coefficients, as publish_model.sh lays them out."""
    root = tmp_path_factory.mktemp("models") / "volatility-5m" / "v3"
    train = synthetic(symbols=("BTCUSDT",))
    model = ml_train.fit_lgbm(train, None, {"n_estimators": 10, "num_leaves": 7, "min_child_samples": 20})
    booster = root.parent / "booster.txt"
    root.mkdir(parents=True)
    model.booster_.save_model(booster)
    mlflow.pyfunc.save_model(
        str(root / "model"),
        python_model=str(ml_train.MODEL_CODE),
        artifacts={"booster": str(booster)},
        pip_requirements=[f"lightgbm=={lgb.__version__}"],
    )
    har = {"features": ml_train.HAR_FEATURES, "coef": ml_train.fit_har(train).tolist()}
    (root / ml_train.HAR_ARTIFACT).write_text(json.dumps(har))
    return str(root)


def test_model_version_comes_from_the_published_folder() -> None:
    assert model_version("s3://bucket/ml/models/volatility-5m/v12/") == 12
    with pytest.raises(ValueError, match="does not end with"):
        model_version("s3://bucket/ml/models/volatility-5m/champion")


def test_first_scored_minutes_see_the_hour_before_start(spark: SparkSession) -> None:
    table = gold_table(spark, "bars_history_test", list(range(180)))
    snapshot = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots").first()[0]  # type: ignore[index]
    start, end = DAY + timedelta(minutes=90), DAY + timedelta(minutes=120)

    scored = features_to_score(bars_to_score(spark, table, snapshot, start, end), start, end)
    reference = build_features(spark.table(table)).where(F.col("minute").between(start, end - timedelta(minutes=1)))

    assert HISTORY == timedelta(minutes=60)
    assert sorted(scored.collect()) == sorted(reference.select("minute", *FEATURE_COLUMNS).collect())


def test_the_last_minutes_are_scored_although_their_future_is_unknown(spark: SparkSession) -> None:
    minutes = [*range(0, 10), *range(11, 20)]  # minute 10 missing: no return at 11
    start, end = DAY, DAY + timedelta(minutes=20)
    scored = features_to_score(bars(spark, minutes), start, end)

    scored_minutes = sorted(r["minute"].minute for r in scored.collect())
    assert scored_minutes == [*range(1, 10), *range(12, 20)]  # 19 has no future bar, and is still scored


def test_har_in_spark_equals_the_training_code(spark: SparkSession) -> None:
    frame = synthetic(symbols=("BTCUSDT",)).head(200)[ml_train.HAR_FEATURES]
    coef = [-1.4, 0.06, 0.3, 0.58]

    in_spark = spark.createDataFrame(frame).select(har_udf(coef).alias("har")).toPandas()["har"].to_numpy()

    assert np.array_equal(in_spark, ml_train.predict_har(np.asarray(coef), frame))


def test_predict_writes_both_models_and_a_rerun_replaces_them(spark: SparkSession, model_root: str) -> None:
    source = gold_table(spark, "bars_predict_test", list(range(120)))
    target = "lab.gold.predictions_test"

    for _ in range(2):  # the second run rewrites the same partitions
        predict(spark, source, target, model_root, date(2025, 1, 1), date(2025, 1, 1), "abc1234")

    out = spark.table(target).toPandas()
    features = features_to_score(spark.table(source), DAY, DAY + timedelta(days=1)).toPandas().sort_values("minute")
    lightgbm = out[out["model"] == "lightgbm"].sort_values("minute")
    har = out[out["model"] == "har"].sort_values("minute")
    expected = mlflow.pyfunc.load_model(f"{model_root}/model").predict(features[FEATURE_COLUMNS])

    assert len(out) == 2 * len(features) == 2 * 119
    assert set(out["model_version"]) == {3}
    assert set(out["code_rev"]) == {"abc1234"}
    assert np.array_equal(lightgbm["rv_pred"].to_numpy(), np.asarray(expected))
    coef = json.loads((Path(model_root) / ml_train.HAR_ARTIFACT).read_text())["coef"]
    assert har["rv_pred"].to_numpy() == pytest.approx(ml_train.predict_har(np.asarray(coef), features), rel=1e-12)
    assert pd.Series(lightgbm["minute"].to_numpy()).equals(pd.Series(har["minute"].to_numpy()))
