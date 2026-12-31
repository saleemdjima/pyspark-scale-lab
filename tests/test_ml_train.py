from pathlib import Path

import mlflow
import numpy as np
import pandas as pd
import pytest

from pyspark_scale_lab import ml_model, ml_train
from pyspark_scale_lab.ml_dataset import FEATURE_COLUMNS, LABEL
from pyspark_scale_lab.ml_train import (
    EPS,
    FOLDS,
    HOLDOUT,
    MODEL_NAME,
    fit_har,
    passes,
    predict_har,
    score,
    split,
)


def synthetic(symbols: tuple[str, ...] = ("AAA", "BBB", "CCC"), freq: str = "1h") -> pd.DataFrame:
    """A year of rows per symbol; the label is half of rv_5m plus noise, so a model can beat persistence."""
    rng = np.random.default_rng(0)
    minutes = pd.date_range("2025-01-01", "2025-12-31 23:00", freq=freq)
    frames = []
    for i, symbol in enumerate(symbols):
        n = len(minutes)
        frame = pd.DataFrame({c: rng.random(n) for c in FEATURE_COLUMNS if c != "symbol"})
        frame["rv_5m"] = rng.lognormal(-7 + i, 0.5, n)
        frame["rv_15m"] = frame["rv_5m"] * rng.lognormal(0, 0.1, n)
        frame["rv_60m"] = frame["rv_5m"] * rng.lognormal(0, 0.1, n)
        frame[LABEL] = 0.5 * frame["rv_5m"] * rng.lognormal(0, 0.2, n)  # persistence is biased by 2x
        frame["symbol"] = symbol
        frame["minute"] = minutes
        frames.append(frame)
    df = pd.concat(frames, ignore_index=True)
    df["symbol"] = df["symbol"].astype("category")
    df["month"] = df["minute"].dt.strftime("%Y-%m")
    return df


@pytest.fixture
def tracking(tmp_path: Path) -> Path:
    """Tracking database and artifacts both under tmp_path; by default artifacts would land in ./mlruns."""
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/mlflow.db")
    mlflow.create_experiment(MODEL_NAME, artifact_location=(tmp_path / "artifacts").as_uri())
    return tmp_path


def test_folds_expand_and_december_is_held_out() -> None:
    assert [(t[0], t[-1], v) for t, v in FOLDS] == [
        ("2025-01", "2025-06", "2025-07"),
        ("2025-01", "2025-07", "2025-08"),
        ("2025-01", "2025-08", "2025-09"),
        ("2025-01", "2025-09", "2025-10"),
        ("2025-01", "2025-10", "2025-11"),
    ]
    assert all("2025-12" not in t and v != "2025-12" for t, v in FOLDS)
    assert (HOLDOUT[0][-1], HOLDOUT[1]) == ("2025-11", "2025-12")


def test_embargo_drops_the_last_five_minutes_before_validation() -> None:
    minutes = pd.date_range("2025-06-30 23:50", "2025-07-01 00:05", freq="1min")
    df = pd.DataFrame({"minute": minutes, "month": minutes.strftime("%Y-%m")})
    train, valid = split(df, ["2025-06"], "2025-07")

    # The label at 23:54 covers 23:55-23:59; from 23:55 on, it reaches into July.
    assert train["minute"].max() == pd.Timestamp("2025-06-30 23:54")
    assert valid["minute"].min() == pd.Timestamp("2025-07-01 00:00")


def test_skill_is_measured_against_each_symbol_own_baseline() -> None:
    df = pd.DataFrame(
        {
            "symbol": ["BIG", "BIG", "SMALL", "SMALL"],
            LABEL: [1.0, 1.0, 0.001, 0.001],
            "rv_5m": [2.0, 2.0, 0.002, 0.002],  # baseline MAE: 1.0 and 0.001
        }
    )
    table = score(df, np.array([1.5, 1.5, 0.0015, 0.0015]))  # model MAE: half of each baseline

    assert table.loc["BIG", "skill"] == pytest.approx(0.5)
    assert table.loc["SMALL", "skill"] == pytest.approx(0.5)  # not drowned by BIG


def test_acceptance_needs_median_skill_and_enough_symbols() -> None:
    assert passes({"median_skill": 0.05, "symbols_beating": 15, "qlike": 0.0})
    assert not passes({"median_skill": 0.049, "symbols_beating": 20, "qlike": 0.0})
    assert not passes({"median_skill": 0.30, "symbols_beating": 14, "qlike": 0.0})


def test_har_recovers_a_log_linear_relation() -> None:
    rng = np.random.default_rng(1)
    df = pd.DataFrame({c: rng.lognormal(-6, 1, 1000) for c in ("rv_5m", "rv_15m", "rv_60m")})
    df[LABEL] = np.exp(0.5 + 0.6 * np.log(df["rv_5m"] + EPS) + 0.3 * np.log(df["rv_15m"] + EPS)) - EPS

    coef = fit_har(df)

    assert coef == pytest.approx([0.5, 0.6, 0.3, 0.0], abs=1e-6)
    assert predict_har(coef, df) == pytest.approx(df[LABEL].to_numpy(), rel=1e-6)


def test_model_code_uses_the_same_epsilon() -> None:
    assert ml_model.EPS == EPS


@pytest.mark.usefixtures("tracking")
def test_run_registers_a_challenger_that_serves_predictions(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ml_train, "GRID", [{"num_leaves": 7, "min_child_samples": 20}])
    monkeypatch.setattr(ml_train, "BASE_PARAMS", {**ml_train.BASE_PARAMS, "n_estimators": 50})
    df = synthetic()

    result = ml_train.run(df, {"dataset_id": "test", "gold_snapshot_id": 1, "code_rev": "abc1234"})

    model = mlflow.pyfunc.load_model(f"models:/{MODEL_NAME}@challenger")
    sample = df[FEATURE_COLUMNS[::-1]].head(10).astype({"symbol": str})  # as a client sends it, any order
    pred = model.predict(sample)
    assert result["version"] == "1"
    assert len(pred) == 10
    assert (pred >= 0).all()
    assert result["holdout"]["median_skill"] > 0  # persistence is 2x too high on synthetic data
    assert result["holdout_har"]["median_skill"] > 0  # HAR learns the 0.5 factor through its intercept
    assert np.isfinite(result["median_skill_vs_har"])
    run_id = mlflow.MlflowClient().get_model_version(MODEL_NAME, "1").run_id
    har = mlflow.artifacts.load_dict(f"runs:/{run_id}/{ml_train.HAR_ARTIFACT}")
    assert har["features"] == ml_train.HAR_FEATURES
    assert len(har["coef"]) == 4

    mixed = df[FEATURE_COLUMNS].iloc[::500].astype({"symbol": str})
    only_ccc = mixed[mixed["symbol"] == "CCC"]
    assert model.predict(only_ccc) == pytest.approx(model.predict(mixed)[(mixed["symbol"] == "CCC").to_numpy()])


@pytest.mark.usefixtures("tracking")
def test_a_sampled_run_never_touches_the_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ml_train, "GRID", [{"num_leaves": 7, "min_child_samples": 20}])
    monkeypatch.setattr(ml_train, "BASE_PARAMS", {**ml_train.BASE_PARAMS, "n_estimators": 20})

    result = ml_train.run(
        synthetic(freq="6h"), {"dataset_id": "t", "gold_snapshot_id": 1, "code_rev": "x"}, register=False
    )

    assert result["version"] is None
    assert mlflow.MlflowClient().search_registered_models() == []
