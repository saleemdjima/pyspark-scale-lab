import json
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import pyspark_scale_lab.ml.train as ml_train
from pyspark_scale_lab.dashboard.extract import extract
from pyspark_scale_lab.ml.dataset import FEATURE_COLUMNS, LABEL
from pyspark_scale_lab.ml.monitor import DAILY, DRIFT, monitor
from pyspark_scale_lab.ml.predict import features_to_score
from tests.ml.test_predict import DAY, gold_table

VERSION = 7


@pytest.fixture(scope="module")
def extracted(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, dict[str, object]]:
    """Four hours of one symbol, scored by a fake model and monitored, then extracted."""
    source = gold_table(spark, "bars_extract_test", list(range(240)))
    features = features_to_score(spark.table(source), DAY, DAY + timedelta(days=1))
    predictions = "lab.gold.predictions_extract_test"
    features.select(
        "symbol", "minute", F.explode(F.array(F.lit("lightgbm"), F.lit("har"))).alias("model"), "rv_5m"
    ).select(
        "symbol",
        "minute",
        "model",
        F.lit(VERSION).alias("model_version"),
        (F.col("rv_5m") * F.when(F.col("model") == "har", 0.8).otherwise(0.9)).alias("rv_pred"),
    ).writeTo(predictions).createOrReplace()
    root = tmp_path_factory.mktemp("models") / "volatility-5m" / f"v{VERSION}"
    root.mkdir(parents=True)
    reference = ml_train.feature_reference(features.select(*FEATURE_COLUMNS).toPandas())
    (root / ml_train.REFERENCE_ARTIFACT).write_text(json.dumps(reference))
    monitor(spark, source, predictions, str(root), date(2025, 1, 1), date(2025, 1, 1), "abc1234")

    out = tmp_path_factory.mktemp("dashboard")
    tables = {"gold": source, "predictions": predictions, "daily": DAILY, "drift": DRIFT}
    manifest = extract(spark, tables, str(out), date(2025, 1, 1), date(2025, 1, 1), VERSION, "abc1234")
    return out / str(manifest["extract_id"]), manifest


def test_every_dataset_is_one_file_and_matches_the_manifest(extracted: tuple[Path, dict[str, object]]) -> None:
    root, manifest = extracted
    rows = manifest["rows"]
    assert isinstance(rows, dict)
    for name, count in rows.items():
        files = list((root / name).glob("part-*.parquet"))
        assert len(files) == 1, name
        assert len(pd.read_parquet(files[0])) == count, name
    assert json.loads(next((root / "manifest").glob("part-*")).read_text()) == manifest
    assert rows["bars_1h"] == 4
    assert rows["bars_1m"] == 240
    assert rows["model_daily"] == 2
    assert rows["feature_drift"] == len(ml_train.DRIFT_FEATURES)


def test_hourly_volatility_is_the_root_sum_of_squared_minute_returns(
    extracted: tuple[Path, dict[str, object]],
) -> None:
    root, _ = extracted
    hours = pd.read_parquet(root / "bars_1h")
    minutes = pd.read_parquet(root / "bars_1m")

    ret = minutes["close"].pct_change()
    expected = np.sqrt((ret**2).groupby(minutes["minute"].dt.floor("h")).sum(min_count=1)).to_numpy()

    assert hours["rv_1h"].to_numpy() == pytest.approx(expected, rel=1e-12, nan_ok=True)
    assert hours["close"].dtype == "float64"  # decimals are cast for pandas
    assert str(hours["hour"].dt.tz) == "UTC"  # not naive: written as TIMESTAMP_MICROS


def test_forecasts_put_both_models_next_to_the_realized_volatility(
    extracted: tuple[Path, dict[str, object]],
) -> None:
    root, _ = extracted
    df = pd.read_parquet(root / "forecasts")

    assert list(df.columns) == ["symbol", "minute", "rv_5m", LABEL, "lightgbm", "har"]
    assert df["lightgbm"].to_numpy() == pytest.approx(0.9 * df["rv_5m"].to_numpy())
    assert df["har"].to_numpy() == pytest.approx(0.8 * df["rv_5m"].to_numpy())
    assert df[LABEL].notna().all()
    # The last 5 minutes have no complete future: no label, no row.
    assert df["minute"].max() <= pd.Timestamp(DAY) + pd.Timedelta(minutes=239 - 5)
