"""The contract of the logged model: what it accepts, what it returns, and what the serving clients send."""

import importlib.util
from pathlib import Path
from types import ModuleType

import mlflow
import numpy as np
import pandas as pd
import pytest
from mlflow.exceptions import MlflowException

import pyspark_scale_lab.ml.train as ml_train
from pyspark_scale_lab.ml.dataset import FEATURE_COLUMNS
from tests.ml.test_frozen import SAMPLE

SERVING = Path(__file__).parents[2] / "serving"
# MLflow signature type for each V2 (Open Inference Protocol) datatype the clients send.
V2_TO_MLFLOW = {"BYTES": "string", "INT32": "integer", "FP64": "double"}


def client(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, SERVING / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def df() -> pd.DataFrame:
    # Real rows, so the signature gets the dataset's types: synthetic data has the calendar as floats.
    return pd.read_parquet(SAMPLE).astype({"symbol": "category"})


@pytest.fixture
def logged(tracking: Path, df: pd.DataFrame) -> mlflow.pyfunc.PyFuncModel:
    model = ml_train.fit_lgbm(df, None, {"num_leaves": 7, "min_child_samples": 20, "n_estimators": 20})
    version = ml_train.log_model(model, df)
    return mlflow.pyfunc.load_model(f"models:/{ml_train.MODEL_NAME}/{version}")


def test_signature_lists_exactly_the_features_with_their_types(logged: mlflow.pyfunc.PyFuncModel) -> None:
    inputs = {c.name: c.type.name for c in logged.metadata.get_input_schema().inputs}

    assert list(inputs) == FEATURE_COLUMNS
    assert inputs["symbol"] == "string"
    assert inputs["minute_of_day"] == inputs["day_of_week"] == "integer"
    assert {inputs[c] for c in FEATURE_COLUMNS if c not in ("symbol", "minute_of_day", "day_of_week")} == {"double"}


@pytest.mark.parametrize("name", ["check_parity", "load_test"])
def test_serving_clients_send_the_signature_types(logged: mlflow.pyfunc.PyFuncModel, name: str) -> None:
    inputs = {c.name: c.type.name for c in logged.metadata.get_input_schema().inputs}
    datatypes = client(name).DATATYPES

    sent = {c: V2_TO_MLFLOW[datatypes.get(c, "FP64")] for c in FEATURE_COLUMNS}

    assert sent == inputs


def test_output_is_one_finite_non_negative_value_per_row(logged: mlflow.pyfunc.PyFuncModel, df: pd.DataFrame) -> None:
    x = df[FEATURE_COLUMNS].head(200).astype({"symbol": str})

    pred = np.asarray(logged.predict(x))

    assert pred.shape == (200,)
    assert np.isfinite(pred).all()
    assert (pred >= 0).all()


def test_a_missing_feature_is_refused(logged: mlflow.pyfunc.PyFuncModel, df: pd.DataFrame) -> None:
    x = df[FEATURE_COLUMNS].head(5).astype({"symbol": str}).drop(columns="rv_60m")

    with pytest.raises(MlflowException, match="rv_60m"):
        logged.predict(x)
