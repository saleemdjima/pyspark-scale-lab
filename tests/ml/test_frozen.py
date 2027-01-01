"""Regression test on real data: a frozen sample of the training set (scripts/freeze_ml_sample.py)."""

import json
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

import pyspark_scale_lab.ml.train as ml_train
from pyspark_scale_lab.ml.dataset import OUTPUT_COLUMNS

SAMPLE = Path(__file__).parent / "data" / "rv5m_frozen.parquet"
# The settings of the v1 champion, chosen by the grid on the full dataset.
V1_PARAMS = {"num_leaves": 127, "min_child_samples": 100, "n_estimators": 262}


@pytest.fixture(scope="module")
def sample() -> pd.DataFrame:
    df = pd.read_parquet(SAMPLE)
    return df.astype({"symbol": "category"})


def test_the_sample_says_where_it_comes_from(sample: pd.DataFrame) -> None:
    source = json.loads(pq.read_schema(SAMPLE).metadata[b"frozen_from"])
    assert source["dataset_id"].startswith("rv5m_")
    assert list(sample.columns) == [*OUTPUT_COLUMNS, "month"]
    assert sample.groupby("symbol", observed=True).size().eq(source["train_rows"] + source["holdout_rows"]).all()


def test_lightgbm_passes_the_acceptance_rule_on_real_data(sample: pd.DataFrame) -> None:
    train, holdout = ml_train.split(sample, *ml_train.HOLDOUT)

    model = ml_train.fit_lgbm(train, None, V1_PARAMS)
    result = ml_train.summary(ml_train.score(holdout, ml_train.predict_lgbm(model, holdout)))

    # Measured over 4 sampling seeds: median skill 0.19 to 0.23, 18 to 20 symbols; the rule is 0.05 and 15.
    assert ml_train.passes(result), result
