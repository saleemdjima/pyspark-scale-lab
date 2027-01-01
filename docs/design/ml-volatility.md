# Design: 5-minute volatility forecast

## Goal

Forecast, at the end of each minute, the realized volatility of the next 5 minutes for each
of the 20 symbols, and run that model the way a production team would:
- a versioned training set;
- reproducible training;
- a model registry with promotion rules;
- an online service on Kubernetes and batch inference with the same model;
- drift monitoring.

The model itself stays simple on purpose. This project is about the platform around it.

Not in scope: a trading strategy or PnL, deep learning, real-time features from a stream
(step 12), hyperparameter search beyond a small grid.

## Target

For symbol `s` and minute `t` (the bar that closes at `t + 1 min`):

```
ret_1m(t)       = close(t) / close(t - 1) - 1
rv_next_5m(t)   = sqrt( ret_1m(t+1)² + ... + ret_1m(t+5)² )
```

- The forecast is made once bar `t` is closed. Everything up to and including `t` is
  known, and nothing after it.
- **Rows dropped:** a row is kept only if the minutes `t-1` to `t+5` all have a bar. A
  missing minute has no trade, so its return is undefined, and `lag` would silently
  compute a return across the gap. Gold 2025 has 5,574 missing minutes out of 10,512,000,
  so a few tens of thousands of rows at most are lost. The exact count is to be measured
  in the dataset job.
- **Scale differs by orders of magnitude between symbols**, for example PEPEUSDT and
  BTCUSDT. The model learns `log(rv_next_5m + ε)` with `ε = 1e-6`, and predictions are
  converted back before scoring. Minutes with zero volatility (price unchanged for 5
  minutes) are kept: they are real and frequent on less liquid symbols.

## Features

All features are trailing windows that end at `t` included. They come from `features.py`,
on `range` frames in seconds, so a missing minute shortens a window instead of shifting it.

| Feature | Definition |
|---|---|
| `rv_5m`, `rv_15m`, `rv_60m` | realized volatility over the last 5, 15 and 60 minutes |
| `ret_1m`, `abs_ret_1m` | last return and its absolute value |
| `imbalance_5m` | (aggressive buy volume - aggressive sell volume) / total, last 5 minutes |
| `trades_per_min_5m`, `avg_trade_size_5m` | activity and trade size, last 5 minutes |
| `volume_ratio_5m_60m` | volume of the last 5 minutes over the per-5-minute average of the last 60 |
| `range_5m` | (max high - min low) / close, last 5 minutes |
| `minute_of_day`, `day_of_week` | time of day and day of week, UTC |
| `symbol` | categorical |

A test enforces point-in-time correctness: changing any bar after `t` must change no
feature at `t`. The label is the only column allowed to look ahead.

## Data and versioning

- **Source:** `gold.bars_1m`, 10,506,426 bars, 20 symbols, 2025.
- **Build:** the training set is built by a Spark job on EMR Serverless and written as
  Parquet under `s3://<bucket>/ml/datasets/<dataset_id>/`, partitioned by month. It holds
  about 10.5 M rows and 15 columns, which fits on a laptop.
- **Versioning:** each dataset records the gold snapshot id it was read from, the git sha
  of the code that built it, and its row count per month. Every training run logs these
  three values in MLflow. A model can then be traced back to the exact data and code.

## Validation: walk-forward with an embargo

Random splits would leak the future into training. Folds are therefore built on time,
with an expanding training window:

| Fold | Train | Validate |
|---|---|---|
| 1 | January to June | July |
| 2 | January to July | August |
| ... | ... | ... |
| 5 | January to October | November |

- **December is the holdout.** It is used once, to accept or reject the final model, and
  never for tuning.
- **Embargo:** the last 5 minutes of each training window are dropped, because their
  labels overlap the first minutes of the validation month.

## Baseline, metric and acceptance

- **Baseline (persistence):** `rv_next_5m(t) = rv_5m(t)`. A model that cannot beat
  "the next 5 minutes look like the last 5" is not worth serving.
- **Metric:** MAE on `rv_next_5m`, computed per symbol. Each symbol is scored against its
  own baseline (`skill = 1 - MAE_model / MAE_baseline`), so that the most volatile symbols
  do not dominate the score.
- **QLIKE** is reported next to it. It is the usual loss for volatility forecasts, and it
  penalizes under-forecasting more.
- **Acceptance:** median skill ≥ 5 % across the 20 symbols on every fold and on the
  December holdout, and skill > 0 on at least 15 of the 20 symbols. The thresholds are set
  here, before any training run, so that they cannot be tuned to the results.

## Model

LightGBM regressor on the log target, with a small grid (number of leaves, learning rate,
minimum data per leaf) chosen on folds 1 to 5. It handles the categorical symbol natively,
needs no scaling, and trains in minutes on 10 M rows. A linear model on `log rv_5m`,
`log rv_15m` and `log rv_60m` (HAR-style) is trained as a second reference, to show how
much the gradient boosting adds.

## MLOps

| Concern | Choice |
|---|---|
| Tracking | MLflow tracking server, local first: params, per-fold metrics, skill per symbol, dataset id, gold snapshot id, git sha, model signature |
| Registry | MLflow model `volatility-5m`, aliases `champion` and `challenger`. A new model is registered as challenger and promoted only if it beats both the champion and the baseline on the holdout |
| Packaging | MLflow pyfunc with its input and output signature; the conda/pip environment is pinned |
| Online serving | KServe `InferenceService` with the MLServer runtime (V2 inference protocol), RawDeployment mode, on a local kind cluster. Load test reports p50/p99 latency and requests per second |
| Batch inference | `mlflow.pyfunc.spark_udf` on a copy of the registered version in S3 (`ml/models/volatility-5m/v<n>/`, never overwritten), in a venv packed inside the EMR image and shipped with `spark.archives`. HAR is scored next to it. Written to Iceberg `gold.predictions`, partitioned by model version and day, with `overwritePartitions` so that a rerun is idempotent |
| Monitoring | daily PSI of each numeric feature against its training deciles, logged with the model (alert above 0.2), and daily skill once the labels are known, in `gold.feature_drift` and `gold.model_daily`. Two consecutive calendar days below zero for LightGBM set `retrain_needed` in a status file |
| Orchestration | after `gold_checks`: `ml_predict`, `ml_monitor`, then `retrain_needed` (short circuit) and `ml_dataset` (tasks running `ml/predict.py`, `ml/monitor.py`, `ml/dataset.py`). Training, evaluation and promotion stay manual, because the MLflow server is local and MWAA cannot reach it |
| CI | model contract test (signature, output, refusal of a missing column, types sent by the serving clients), and the acceptance rule on a frozen sample of real data |

Batch and online inference load the same registered version. Features are computed by the
same code in both paths, which avoids training-serving skew.

## Risks

| Risk | Mitigation |
|---|---|
| Leakage through a window or a join | point-in-time test, label built in a separate step, embargo |
| Regime change (2025 is one year) | walk-forward folds show the variance of skill over time; drift monitoring in production |
| Heavy tails: a few extreme minutes dominate MAE | log target for training, QLIKE reported, skill per symbol |
| Most of the signal is in `rv_5m` itself | the persistence baseline and the HAR model measure exactly what the extra features add |

## Open questions

- Whether the online service should compute features itself or receive them.
  - First version: it receives them, and the contract test checks the schema.
  - A shared feature definition (feature store) is out of scope.
- Whether MLflow artifacts go to S3 or stay local. Decided: the tracking server stays
  local, and each published version is copied to S3 with its HAR coefficients and drift
  reference (`scripts/publish_model.sh`).

## Measured after the build

- December batch on EMR: 89 s, 888,698 forecasts per model. LightGBM matches the local
  model exactly on the 14,671 shared rows; HAR differs on one row by 1e-15.
- December monitoring: no day with a negative skill, so no retraining. The PSI alerts
  follow the calendar, not the model: weekends average 0.60 on `rv_60m` against 0.14 on
  weekdays, and the correlation of that PSI with the day's skill is 0.06. A daily PSI
  against a whole-year reference confuses seasonality with drift; a reference per day
  type or a 7-day window is the next step. The skill rule is kept as the trigger.
