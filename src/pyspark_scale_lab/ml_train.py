"""Walk-forward training of the 5-minute volatility model, tracked and registered in MLflow."""

import argparse
import json
import tempfile
from pathlib import Path
from statistics import median
from typing import Any

import lightgbm as lgb
import mlflow
import numpy as np
import pandas as pd
from mlflow.exceptions import MlflowException
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient

from pyspark_scale_lab.ml_dataset import FEATURE_COLUMNS, HORIZON, LABEL

EPS = 1e-6
EMBARGO = pd.Timedelta(minutes=HORIZON)
HAR_FEATURES = ["rv_5m", "rv_15m", "rv_60m"]
MONTHS = [f"2025-{m:02d}" for m in range(1, 13)]
# Expanding window: January-June -> July, ..., January-October -> November.
FOLDS = [(MONTHS[:k], MONTHS[k]) for k in range(6, 11)]
HOLDOUT = (MONTHS[:11], MONTHS[11])
# Acceptance, fixed in docs/design/ml-volatility.md before any training.
MIN_MEDIAN_SKILL = 0.05
MIN_SYMBOLS_BEATING = 15
MODEL_NAME = "volatility-5m"
MODEL_CODE = Path(__file__).with_name("ml_model.py")
HAR_ARTIFACT = "har_coefficients.json"
REFERENCE_ARTIFACT = "feature_reference.json"
# Calendar and symbol are uniform by construction: only these can drift.
DRIFT_FEATURES = [c for c in FEATURE_COLUMNS if c not in ("symbol", "minute_of_day", "day_of_week")]
BASE_PARAMS: dict[str, Any] = {
    "objective": "regression",
    "learning_rate": 0.05,
    "n_estimators": 2000,
    "subsample": 0.8,
    "subsample_freq": 1,
    "colsample_bytree": 0.8,
    "random_state": 42,
    "verbose": -1,
}
GRID = [{"num_leaves": leaves, "min_child_samples": child} for leaves in (31, 127) for child in (100, 1000)]


def load_dataset(path: Path, sample: float = 1.0) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Read the Parquet dataset and its manifest. Minutes become naive UTC, symbol a category."""
    manifest = json.loads(next((path / "manifest").glob("part-*")).read_text())
    df = pd.read_parquet(path / "data")
    if sample < 1.0:
        df = df.sample(frac=sample, random_state=0)
    df["minute"] = pd.to_datetime(df["minute"], utc=True).dt.tz_localize(None)
    df["month"] = df["month"].astype(str)
    df["symbol"] = df["symbol"].astype("category")
    return df.sort_values(["symbol", "minute"], ignore_index=True), manifest


def split(df: pd.DataFrame, train_months: list[str], valid_month: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Train on whole months before the validation month, minus the embargo; validate on one month."""
    valid_start = pd.Timestamp(f"{valid_month}-01")
    # A label at t covers t+1..t+5: from valid_start - 5 min on, it overlaps the validation month.
    train = df[df["month"].isin(train_months) & (df["minute"] < valid_start - EMBARGO)]
    return train, df[df["month"] == valid_month]


def log_target(df: pd.DataFrame) -> np.ndarray:
    """The model learns log(rv + EPS): symbols differ by orders of magnitude."""
    return np.asarray(np.log(df[LABEL].to_numpy(dtype=float) + EPS))


def to_rv(log_pred: np.ndarray) -> np.ndarray:
    """Back from the log scale; a volatility is never negative."""
    return np.asarray(np.clip(np.exp(log_pred) - EPS, 0.0, None))


def har_design(df: pd.DataFrame) -> np.ndarray:
    """Intercept and log realized volatility over 5, 15 and 60 minutes."""
    logs = np.log(df[HAR_FEATURES].to_numpy(dtype=float) + EPS)
    return np.column_stack([np.ones(len(df)), logs])


def fit_har(train: pd.DataFrame) -> np.ndarray:
    """Least squares on the log scale: the linear reference for LightGBM."""
    coef, *_ = np.linalg.lstsq(har_design(train), log_target(train), rcond=None)
    return np.asarray(coef)


def predict_har(coef: np.ndarray, df: pd.DataFrame) -> np.ndarray:
    return to_rv(har_design(df) @ coef)


def feature_reference(train: pd.DataFrame) -> dict[str, dict[str, list[float]]]:
    """Training deciles of each feature and the share of rows per bin, the reference of the drift PSI."""
    reference = {}
    for column in DRIFT_FEATURES:
        x = train[column].to_numpy(dtype=float)
        # Ties (many zero returns) merge deciles, so a feature can have fewer than 10 bins.
        edges = np.unique(np.quantile(x, np.linspace(0.1, 0.9, 9)))
        counts = np.bincount(np.searchsorted(edges, x, side="right"), minlength=len(edges) + 1)
        reference[column] = {"edges": edges.tolist(), "expected": (counts / len(x)).tolist()}
    return reference


def predict_lgbm(model: lgb.LGBMRegressor, df: pd.DataFrame) -> np.ndarray:
    return to_rv(np.asarray(model.predict(df[FEATURE_COLUMNS])))


def fit_lgbm(train: pd.DataFrame, valid: pd.DataFrame | None, params: dict[str, Any]) -> lgb.LGBMRegressor:
    """Early stopping on the validation month when there is one; the holdout never gets one."""
    model = lgb.LGBMRegressor(**{**BASE_PARAMS, **params})
    if valid is None:
        model.fit(train[FEATURE_COLUMNS], log_target(train))
    else:
        model.fit(
            train[FEATURE_COLUMNS],
            log_target(train),
            eval_X=valid[FEATURE_COLUMNS],
            eval_y=log_target(valid),
            callbacks=[lgb.early_stopping(50, verbose=False)],
        )
    return model


def score(df: pd.DataFrame, pred: np.ndarray) -> pd.DataFrame:
    """MAE, skill against persistence (rv_5m) and QLIKE, per symbol."""
    y = df[LABEL].to_numpy()
    ratio = (y + EPS) ** 2 / (pred + EPS) ** 2
    frame = pd.DataFrame(
        {
            "symbol": df["symbol"].astype(str).to_numpy(),
            "err_model": np.abs(y - pred),
            "err_baseline": np.abs(y - df["rv_5m"].to_numpy()),
            "qlike": ratio - np.log(ratio) - 1,
        }
    )
    table = frame.groupby("symbol").agg(
        mae_model=("err_model", "mean"), mae_baseline=("err_baseline", "mean"), qlike=("qlike", "mean")
    )
    table["skill"] = 1 - table["mae_model"] / table["mae_baseline"]
    return table


def summary(table: pd.DataFrame) -> dict[str, float]:
    return {
        "median_skill": float(table["skill"].median()),
        "symbols_beating": float((table["skill"] > 0).sum()),
        "qlike": float(table["qlike"].mean()),
    }


def passes(s: dict[str, float]) -> bool:
    return s["median_skill"] >= MIN_MEDIAN_SKILL and s["symbols_beating"] >= MIN_SYMBOLS_BEATING


def walk_forward(df: pd.DataFrame, params: dict[str, Any]) -> tuple[list[dict[str, float]], list[int]]:
    """Fold summaries and best iterations for one parameter set."""
    summaries, iterations = [], []
    for train_months, valid_month in FOLDS:
        train, valid = split(df, train_months, valid_month)
        model = fit_lgbm(train, valid, params)
        summaries.append(summary(score(valid, predict_lgbm(model, valid))))
        iterations.append(int(model.best_iteration_))
    return summaries, iterations


def log_folds(summaries: list[dict[str, float]]) -> None:
    for i, s in enumerate(summaries, start=1):
        mlflow.log_metrics({f"fold{i}_{k}": v for k, v in s.items()})
    mlflow.log_metric("min_fold_median_skill", min(s["median_skill"] for s in summaries))
    mlflow.set_tag("passes_all_folds", str(all(passes(s) for s in summaries)))


def champion_skill(client: MlflowClient) -> float | None:
    """Holdout median skill of the current champion, or None if there is none."""
    try:
        version = client.get_model_version_by_alias(MODEL_NAME, "champion")
    except MlflowException:
        return None
    if version.run_id is None:
        return None
    return client.get_run(version.run_id).data.metrics.get("holdout_median_skill")


def log_model(model: lgb.LGBMRegressor, sample: pd.DataFrame) -> str:
    """Log the pyfunc (code + booster file) and register it; returns the new version."""
    with tempfile.TemporaryDirectory() as tmp:
        booster = Path(tmp) / "booster.txt"
        model.booster_.save_model(booster)
        x = sample[FEATURE_COLUMNS]
        # Clients send the symbol as a string; the model turns it back into a category.
        x_str = x.assign(symbol=x["symbol"].astype(str))
        info = mlflow.pyfunc.log_model(
            name="model",
            python_model=str(MODEL_CODE),
            artifacts={"booster": str(booster)},
            signature=infer_signature(x_str, predict_lgbm(model, sample)),
            input_example=x_str.head(5),
            pip_requirements=[f"lightgbm=={lgb.__version__}", f"pandas=={pd.__version__}", f"numpy=={np.__version__}"],
            registered_model_name=MODEL_NAME,
        )
    return str(info.registered_model_version)


def run(df: pd.DataFrame, manifest: dict[str, Any], register: bool = True) -> dict[str, Any]:
    """Grid on the folds, HAR reference, final fit on January-November, one look at December.

    register=False (sampled dry runs) logs metrics but never touches the model registry.
    """
    client = MlflowClient()
    mlflow.set_experiment(MODEL_NAME)
    with mlflow.start_run(run_name=f"walk-forward-{manifest['dataset_id']}"):
        mlflow.log_params(
            {
                "dataset_id": manifest["dataset_id"],
                "gold_snapshot_id": manifest["gold_snapshot_id"],
                "dataset_code_rev": manifest["code_rev"],
                "rows": len(df),
                "registered": register,
            }
        )

        with mlflow.start_run(run_name="har", nested=True):
            log_folds([summary(score(v, predict_har(fit_har(t), v))) for t, v in (split(df, *f) for f in FOLDS)])

        results = []
        for params in GRID:
            with mlflow.start_run(run_name=f"lgbm-{params['num_leaves']}-{params['min_child_samples']}", nested=True):
                mlflow.log_params(params)
                summaries, iterations = walk_forward(df, params)
                log_folds(summaries)
                mlflow.log_metric("median_best_iteration", median(iterations))
                results.append((min(s["median_skill"] for s in summaries), params, summaries, iterations))

        # Best worst fold: a model that is good on average but fails one month is not kept.
        _, best, best_folds, iterations = max(results, key=lambda r: r[0])
        with mlflow.start_run(run_name="holdout", nested=True):
            final_params = {**best, "n_estimators": int(median(iterations))}
            mlflow.log_params(final_params)
            train, holdout = split(df, *HOLDOUT)
            har_coef = fit_har(train)
            har_table = score(holdout, predict_har(har_coef, holdout))
            model = fit_lgbm(train, None, final_params)
            table = score(holdout, predict_lgbm(model, holdout))
            result = summary(table)
            har_result = summary(har_table)
            vs_har = float((1 - table["mae_model"] / har_table["mae_model"]).median())
            mlflow.log_metrics({f"holdout_{k}": v for k, v in result.items()})
            mlflow.log_metrics({f"holdout_har_{k}": v for k, v in har_result.items()})
            mlflow.log_metric("holdout_median_skill_vs_har", vs_har)
            # The batch job scores HAR next to the model, with the coefficients of this run.
            mlflow.log_dict({"features": HAR_FEATURES, "coef": har_coef.tolist()}, HAR_ARTIFACT)
            mlflow.log_dict(feature_reference(train), REFERENCE_ARTIFACT)
            mlflow.log_table(
                table.join(har_table, suffixes=("", "_har")).reset_index(), artifact_file="holdout_by_symbol.json"
            )
            accepted = passes(result) and all(passes(s) for s in best_folds)
            version, promoted = None, False
            if register:
                version = log_model(model, holdout)
                client.set_registered_model_alias(MODEL_NAME, "challenger", version)
                current = champion_skill(client)
                promoted = accepted and (current is None or result["median_skill"] > current)
                if promoted:
                    client.set_registered_model_alias(MODEL_NAME, "champion", version)
            mlflow.set_tags({"accepted": str(accepted), "promoted": str(promoted)})
    return {
        "params": final_params,
        "holdout": result,
        "holdout_har": har_result,
        "median_skill_vs_har": vs_har,
        "accepted": accepted,
        "promoted": promoted,
        "version": version,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Train, evaluate and register the 5-minute volatility model.")
    parser.add_argument("--dataset", required=True, type=Path, help="local copy of ml/datasets/<dataset_id>")
    parser.add_argument("--tracking-uri", default="http://127.0.0.1:5000")
    parser.add_argument("--sample", type=float, default=1.0, help="fraction of rows, for a quick dry run")
    args = parser.parse_args()

    mlflow.set_tracking_uri(args.tracking_uri)
    df, manifest = load_dataset(args.dataset, args.sample)
    print(json.dumps(run(df, manifest, register=args.sample == 1.0), indent=2))


if __name__ == "__main__":
    main()
