# PySpark Scale Lab

![ci](https://github.com/saleemdjima/pyspark-scale-lab/actions/workflows/ci.yaml/badge.svg)

A batch lakehouse on AWS built from a full year of Binance spot trades: 20 symbols, 2025,
525 GB of raw CSV, 7.1 billion trades. Spark on EMR Serverless writes Apache Iceberg tables
registered in the Glue catalog; Athena queries them. Every layout, tuning and maintenance
choice below was measured on this data, and the measurements are in this file.

**Live dashboard:** https://dd022n3lheb5j.cloudfront.net/ shows the market, a LightGBM
volatility forecast against HAR, and its drift, for December 2025. It scales to zero, so
the first visit after a quiet spell waits a few seconds for Lambda to start.

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Binance"]
        direction TB
        archives["Monthly trade archives<br/>20 symbols, 2025"]
        api["exchangeInfo API<br/>symbol rules"]
    end

    subgraph LAKE["Amazon S3 · KMS-encrypted"]
        direction TB
        raw[("raw/<br/>525 GB CSV, byte for byte")]
        subgraph ICE["Apache Iceberg tables · AWS Glue Data Catalog"]
            direction TB
            silver[("silver.trades<br/>7.1 B rows · 32.6 GB · days(event_ts)<br/>sorted by symbol, event_ts")]
            gold[("gold.bars_1m<br/>10.5 M one-minute bars")]
            ref[("ref.symbols<br/>tick size, lot size")]
        end
    end

    subgraph EMR["Amazon EMR Serverless · Spark 4.0"]
        direction TB
        jsilver["silver.py<br/>insert-only MERGE"]
        jgold["gold.py<br/>rebuild whole days"]
        jref["ref.py<br/>replace snapshot"]
        jchecks["completeness.py, gold_checks.py<br/>fail the run on any gap"]
    end

    ec2["Amazon EC2<br/>download, checksum, unzip"]
    mwaa["Amazon MWAA · Airflow 3.3.1<br/>market_trades_monthly"]
    athena["Amazon Athena<br/>1 GiB scan cutoff per query"]

    archives --> ec2 --> raw
    api -- "fetch_exchange_info.sh" --> raw
    raw --> jsilver --> silver
    silver --> jgold --> gold
    raw --> jref --> ref
    silver --> jchecks
    gold --> jchecks
    silver -.-> athena
    gold -.-> athena
    ref -.-> athena
    mwaa == "waits for raw/, starts each job" ==> EMR

    classDef source fill:#f2f3f3,stroke:#545b64,color:#16191f
    classDef compute fill:#ed7100,stroke:#b35400,color:#ffffff
    classDef storage fill:#7aa116,stroke:#4d6b09,color:#ffffff
    classDef table fill:#ffffff,stroke:#7aa116,stroke-width:2px,color:#16191f
    classDef analytics fill:#8c4fff,stroke:#5a2fb3,color:#ffffff
    class archives,api source
    class ec2,jsilver,jgold,jref,jchecks compute
    classDef orchestrator fill:#e7157b,stroke:#a10f56,color:#ffffff
    class mwaa orchestrator
    class raw storage
    class silver,gold,ref table
    class athena analytics
    style SRC fill:#fafafa,stroke:#aab7b8
    style LAKE fill:#f4f9ec,stroke:#7aa116
    style ICE fill:#ffffff,stroke:#7aa116,stroke-dasharray:4 3
    style EMR fill:#fff4eb,stroke:#ed7100
```

Solid arrows are Spark or ingestion writes and the reads of the checks; dotted arrows are
Athena reads; the thick arrow is orchestration. Terraform in `infra/` creates every AWS resource shown, plus IAM roles, KMS
keys and budgets; `scripts/bootstrap_state.sh` creates the Terraform state bucket.

Stack: EMR Serverless `emr-spark-8.0.0` (Spark 4.0.2, Iceberg 1.10.1, Python 3.13), Glue
Data Catalog, S3 with KMS encryption, Athena, Amazon MWAA (Airflow 3.3.1, Python 3.12),
Terraform. The dashboard: Dash 4 in a container image on AWS Lambda, behind CloudFront.
Region `eu-central-1`.

## Tables

`lab.silver.trades`: one row per trade.

| Column | Type | Note |
|---|---|---|
| `symbol` | string | |
| `trade_id` | bigint | unique and consecutive per symbol |
| `event_ts` | timestamp | UTC, microseconds |
| `price`, `quantity` | decimal(20, 8) | no floating point |
| `is_buyer_maker` | boolean | |
| `is_best_match` | boolean | added by a schema migration, NULL before March 2025 |

- Written with an insert-only `MERGE INTO` on `(symbol, trade_id, event_ts)`: rerunning a
  month adds nothing.
- Partitioned by `days(event_ts)`, write distribution hash by partition, files sorted by
  `(symbol, event_ts)`.

`lab.gold.bars_1m`: one row per symbol and minute (open, high, low, close, volume,
trade_count, notional, vwap, buy_volume, sell_volume). A run recomputes whole days from
silver and replaces only those partitions (`overwritePartitions`), so it is idempotent.
Prices are decimal(20, 8); `vwap` is decimal(38, 12).

`lab.ref.symbols`: one row per symbol, replaced as a whole from a raw `exchangeInfo`
snapshot kept under `raw/ref/`. Previous versions stay reachable as Iceberg snapshots.

## Full-year load

One month per EMR job, in series: two concurrent `MERGE` commits on the same table
conflict, and one job already uses the 64-vCPU account quota (15 executors of 4 cores and
a 4-core driver).

| Month | Trades | Files | Silver job |
|---|---|---|---|
| January | 812,782,836 | 37 | 229 s |
| February | 747,317,096 | 64 | 238 s |
| March | 605,248,166 | 58 | 213 s |
| April | 479,690,612 | 46 | 207 s |
| May | 581,924,536 | 51 | 253 s |
| June | 396,529,810 | 37 | 214 s |
| July | 541,729,679 | 48 | 242 s |
| August | 567,583,867 | 48 | 268 s |
| September | 423,373,625 | 36 | 234 s |
| October | 750,829,410 | 68 | 290 s |
| November | 697,343,422 | 60 | 310 s |
| December | 500,058,305 | 47 | 281 s |
| **2025** | **7,104,411,364** | **600 (32.6 GB)** | |

Gold was then rebuilt month by month, each month followed by its checks: 24 jobs, 55
minutes, 10,506,426 bars (365 files, 507 MB).

## Data quality

Every check is a Spark job that exits non-zero on a failure, so a bad month stops the
backfill instead of flowing downstream.

- **Completeness.** Binance trade ids are consecutive per symbol, so a month is complete
  when `max(trade_id) - min(trade_id) + 1 = count`, and each month starts one id after the
  previous one ends. Result for 2025: 240 symbol-months, 0 missing and 0 duplicate trades,
  96 s.
- **Gold bar invariants**, in one pass: open, close and vwap within `[low, high]`, volume
  positive, buy plus sell volume equal to volume.
- **Silver to gold reconciliation**: trade count per symbol and day, compared with a full
  outer join so that a day missing on either side shows up. Result: 0 mismatched days.
- 10,506,426 bars out of 10,512,000 possible minutes; the 5,574 missing minutes have no
  trade, which the reconciliation proves.

The first version of the vwap check passed on a wrong table. The vwap was stored as
`decimal(38, 6)` because Spark falls back to 6 digits of scale when a decimal division
overflows, so a PEPEUSDT vwap of 0.000018103464 was stored as 0.000018, below the bar's
low of 0.00001807. The check compared `decimal(38, 6)` with `decimal(20, 8)`, Spark
rounded both to 6 digits, and the comparison turned into an equality. Both sides now cast
to `decimal(38, 12)` before comparing, the division bounds its input types, and the fixed
check failed on the old table (84,959 bars) before passing on the rebuilt one.

## Orchestration: Airflow on Amazon MWAA

`airflow/dags/market_trades_monthly.py` runs the pipeline once a month on Airflow 3.3.1
(Amazon MWAA, `mw1.micro`). Airflow only orchestrates: each task is an API call to EMR
Serverless, and Spark does all the work.

```text
raw_month_ready  >>  silver  >>  completeness  >>  gold  >>  gold_checks
  S3KeySensor          EmrServerlessStartJobOperator (deferrable), pool "emr"

gold_checks  >>  ml_predict  >>  ml_monitor  >>  retrain_needed  >>  ml_dataset
                                                 ShortCircuitOperator
```

The model tasks score the month with the published version, monitor it, and rebuild the
training set only when the status asks for retraining. Training stays manual: the MLflow
server runs locally and MWAA cannot reach it. The DAG tests cover these tasks; the MWAA
run above predates them.

| Choice | Why |
|---|---|
| `CronDataIntervalTimetable("0 0 1 * *")` | each run processes the month that just ended, read from `data_interval_start` and `data_interval_end`, never from the clock |
| `catchup=False` | enabling the DAG creates one run for the last complete month; past months are replayed on purpose with a backfill |
| sensor in `reschedule` mode, 1-hour poke, 3-day timeout | waits for the 20 monthly archives without holding a worker slot between checks |
| deferrable EMR tasks | the worker submits the job and frees its slot; the triggerer polls EMR asynchronously |
| pool `emr`, 1 slot, `include_deferred` | one Spark job at a time: one job already uses the 64-vCPU quota, and two `MERGE` commits on the same table conflict. Without `include_deferred`, a deferred task would free its slot and a second job could start |
| `max_active_runs=1`, 2 retries with backoff on loads, 0 on checks | a failed check is a data problem, retrying it hides nothing |
| code pinned per commit | `scripts/deploy_dags.sh` publishes `src/` under `code/<sha>/` and writes the sha to the `code_rev` Airflow Variable |

Infrastructure is in `infra/mwaa.tf`, behind `enable_mwaa` (off by default):
- a dedicated VPC with two private subnets in two zones, a NAT gateway and a free S3
  gateway endpoint;
- a versioned DAG bucket;
- Airflow Variables in SSM Parameter Store, so nothing is configured by hand in the UI;
- log groups with a retention;
- an execution role that may start jobs on this EMR application only, and pass only the
  Spark role, only to EMR Serverless.

The environment took 35 minutes to create. It was destroyed the same day.

### Backfill on MWAA

Backfill of October to December 2025, with all runs reprocessed even though the months
were already loaded, to test idempotence:

| Month | Run | Gold bars replaced |
|---|---|---|
| October | 13 min 53 s | 892,379 |
| November | 12 min 40 s | 863,676 |
| December | 12 min 44 s | 890,704 |

- **3 runs in 39 minutes, 12 EMR jobs.** No row was duplicated, and both totals are
  unchanged: 7,104,411,364 trades in silver, 10,506,426 bars in gold.
- **Silver** got one `append` snapshot per month, each adding zero rows.
- **Gold** got one `overwrite` per month, with deleted rows equal to added rows.
- **Every replay still adds a snapshot**, so `expire_snapshots` stays part of maintenance.

![silver deferred while its EMR job runs](docs/img/airflow/silver-deferred.png)

`silver` of October is deferred (purple) while its EMR job runs. The scheduled run on the
right waits for November 2026 files that do not exist yet: its sensor is up for
reschedule, and the downstream tasks were skipped.

![graph view during the backfill](docs/img/airflow/graph-backfill.png)

The same task in the graph view: five tasks, no transformation code.

![emr pool](docs/img/airflow/pool-emr.png)

The `emr` pool's only slot is held by a deferred task. The default pool is empty, because
a sensor in reschedule mode holds no slot between checks.

Measured during the demo:
- The backfill range applies to `logical_date`, the start of the interval; the run id
  carries the trigger date.
- A backfill has its own `max_active_runs`: it ran while a scheduled run was still active.
- The DAG appeared about 5 minutes after its upload to S3, once the DAG bundle refreshed.

## ML training set: 5-minute volatility

The next step forecasts each symbol's realized volatility over the next 5 minutes, from
gold bars. The design, validation scheme and acceptance thresholds are fixed in
[docs/design/ml-volatility.md](docs/design/ml-volatility.md) before any training. The
training set is built by `ml/dataset.py` on EMR Serverless.

- **Point in time.** Every feature is a trailing window that ends at minute `t`; only the
  label, `rv_next_5m`, looks at `t+1` to `t+5`. A test shifts a later bar and checks that
  no feature before it changes.
- **No return across a gap.** `lag` would compute a return between minutes that are
  several minutes apart, so the return after a missing minute is null. A row is kept only
  if minutes `t-1` to `t+5` all have a bar.
- **Pinned and traceable.** The job reads gold at its current Iceberg snapshot and writes
  Parquet under `ml/datasets/rv5m_<gold snapshot>_<git sha>/`, with a manifest of the
  snapshot, the commit and the row counts per month. Same snapshot and same code give the
  same folder, so a rerun overwrites it.

| Measured | |
|---|---|
| Job | 98 s on EMR Serverless; one shuffle for all windows (physical plan) |
| Rows kept | 10,476,039 |
| Rows dropped | 30,387 (0.29 %); kept plus dropped equals gold's 10,506,426 bars |
| Missing minutes in December | 2,096 of the year's 5,574, against 83 to 718 for other months |

An isolated missing minute removes 6 rows (the bars from `g-5` to `g+1`), and the first
and last minutes of the year remove 120 more, so the drop is at most 33,564; gaps that
cluster share rows, hence 30,387. December, the holdout month, drops 11,257 rows (1.3 % of
its bars): its gaps are on 12 of the 20 symbols, NEARUSDT (495 minutes), DOTUSDT (312)
and AVAXUSDT (293) first; BTC, ETH and six others have none. Scores are reported per
symbol, so these symbols are judged on slightly fewer minutes, not mixed with the liquid
ones.

## ML model: LightGBM against HAR

`ml/train.py` trains on the training set locally and tracks everything in MLflow: dataset
id, gold snapshot, git sha, parameters, metrics per fold and per symbol.

- **Walk-forward.** Five folds train on January to June, then add one month at a time and
  test on July to November. The last 5 minutes before each test month are dropped
  (embargo), because their labels overlap it. December is scored once, at the end.
- **Two references.** Persistence (`rv_next_5m = rv_5m`) gives the skill,
  `1 - MAE_model / MAE_persistence`, computed per symbol. HAR (Corsi, 2009) regresses the
  next 5 minutes on the last 5, 15 and 60 minutes: four coefficients fitted by least
  squares, nothing to tune. It measures what the gradient-boosted trees add beyond the
  volatility itself.
- **Selection.** Four LightGBM settings (`num_leaves` 31 or 127, `min_child_samples` 100
  or 1000) are compared on their worst fold. The final model uses the median best
  iteration of the folds.

| Measured | HAR | LightGBM |
|---|---|---|
| Median skill, folds July to November | 18.9 to 22.0 % | 21.3 to 24.5 % |
| Median skill, December holdout | 21.65 % | 24.29 % |
| Symbols beating persistence, December | 20 of 20 | 20 of 20 |
| QLIKE, December | 0.752 | 0.701 |

- **The four LightGBM settings land within 0.1 point** of each other on every fold. The
  one with 127 leaves and 100 samples per leaf was kept, with 262 trees.
- **Against HAR, LightGBM gains a median 3.4 % of MAE per symbol** in December. Most of
  the forecast is the recent volatility, which HAR already captures.
- **October is the exception.** LightGBM has the better MAE but a worse QLIKE than HAR
  (about 0.72 against 0.633). QLIKE punishes under-forecasts of large moves, so this
  points to a few volatile minutes; not analysed yet.
- **Registry.** The model passes the acceptance rule (median skill of 5 % or more, 15
  symbols or more beating persistence), is registered as `volatility-5m` version 1 and
  takes the `champion` alias. A second run with the same data and code gave the same
  scores to the last digit; it stays `challenger`, because promotion requires being
  strictly better. A run on a sample never registers.
- **No pickle.** The model is logged as code (`ml/model.py`) with the LightGBM booster as
  a text file, so it loads under any Python that has the pinned libraries.

## Serving: MLServer on KServe

The `champion` model is copied from the registry into a container image, one image per
model version (`serving/`). [MLServer](https://github.com/SeldonIO/MLServer) answers the
V2 inference protocol (`/v2/models/volatility-5m/infer`). KServe, in Standard mode, turns
an `InferenceService` into a Kubernetes Deployment and Service, without Knative. It runs
on a local [kind](https://kind.sigs.k8s.io/) cluster.

- **Python 3.12 in the image.** `mlserver-mlflow` does not support 3.13 yet. Nothing is
  unpickled, so the version gap with training is safe, and the parity check proves it.
- **Locked down.** Read-only root filesystem, non-root user, all capabilities dropped,
  `/tmp` as the only writable path. Readiness waits for the model to load.
- **Parity.** `check_parity.py` sends 50 December rows to the server and compares them
  with the MLflow model loaded locally. The difference is 0.0, in Docker and through
  Kubernetes.

Load test (`load_test.py`, 200 requests per case, container limited to 2 CPUs):

| One row per request | Requests/s | p50 | p99 |
|---|---|---|---|
| Default image, 1 in flight | 13 | 94 ms | 109 ms |
| Default image, 16 in flight | 19 | 808 ms | 1,001 ms |
| `OMP_NUM_THREADS=1`, 1 in flight | 121 | 8.1 ms | 10.4 ms |
| `OMP_NUM_THREADS=1`, 2 workers, 16 in flight | 222 | 70 ms | 95 ms |

- **One OpenMP thread is about 10 times faster.** LightGBM starts one thread per host
  core (12 here) inside a 2-CPU quota, and the threads wait for each other. The image now
  sets one thread, and the deployment runs one MLServer worker per CPU.
- **The cost is per request, not per row.** 100 rows per request give about 8,000 rows/s
  against 121 for single rows: HTTP, JSON and DataFrame conversion dominate. A portfolio
  rescored every day belongs in a batch job, not in this endpoint.
- **Through `kubectl port-forward` on kind,** the same setup gives 84 requests/s for
  single rows and 185 with 16 in flight. The tunnel adds about 2.6 ms per request, so it
  is used to check the service, not to benchmark it.

## Batch scoring and monitoring

Online serving answers one request at a time. The dashboard and the monitoring read
every minute of a month, so the same model version also scores in batch on EMR
(`ml/predict.py`), into the Iceberg table `gold.predictions`. Each row is the forecast
made at that minute with the data known at that minute: a replay of what the service
would have answered.

- **Same model, same features.** The registered version is copied once to
  `s3://<bucket>/ml/models/volatility-5m/v<n>/`, next to the HAR coefficients and the
  drift reference of the same training run (`scripts/publish_model.sh`). A folder is never
  overwritten; a new model is a new version. The job loads it with
  `mlflow.pyfunc.spark_udf` and builds its features with the code of the training set.
- **A packed Python environment.** The EMR image has Python 3.13 without NumPy, pandas or
  LightGBM, and EMR Serverless publishes no base image for 8.0.0 to extend.
  `scripts/build_ml_env.sh` builds a venv inside the EMR image, packs it with `venv-pack`
  and names it by the hash of its requirements; Spark unpacks it on every executor
  (`spark.archives`).
- **Idempotent.** Rows are partitioned by model version and day and written with
  `overwritePartitions`: a rerun replaces the same days of the same version.

December on EMR: 89 seconds, 888,698 forecasts per model for the 20 symbols. On the
14,671 rows the training set and the table share, LightGBM is identical to the local
model (largest difference 0.0); HAR differs on one row by 1e-15, from the order of a sum.

`ml/monitor.py` then compares each day with training, once its labels are known:

- **Drift.** The PSI of each of the 10 numeric features against its training deciles,
  `sum((a - e) * ln(a / e))` over the bins, shares floored at 1e-4. Above 0.2 is an alert.
- **Skill.** The training metrics, per day: median skill over symbols, symbols beating
  persistence, mean QLIKE. Written to `gold.feature_drift` and `gold.model_daily`.
- **Retraining.** Two calendar days in a row with a negative median skill for LightGBM.
  The job writes a status file that the DAG reads.

| December, per day | HAR | LightGBM |
|---|---|---|
| Median skill | 18.7 to 25.0 % | 21.5 to 26.4 % |
| Mean of the daily median skill | 21.8 % | 24.1 % |
| Fewest symbols beating persistence | 20 of 20 | 19 of 20 |
| Mean QLIKE | 0.754 | 0.702 |

- **No retraining needed:** no day has a negative skill. The 879,447 labelled rows are
  exactly the December rows of the training set, rebuilt from gold by another job.
- **The drift alerts are the calendar.** Seven features cross 0.2 on 5 to 13 days. For
  `rv_60m`, the 8 weekend days average 0.60 against 0.14 on weekdays, and the 12 alerts
  are weekends, the holidays (24, 25, 30 and 31 December) and 1 December. The correlation
  between that PSI and the day's skill is 0.06. Calm days fill the low bins of a
  reference that mixes the whole year, while the model does as well as usual. This is
  why the skill, not the PSI, triggers retraining. A reference per day type or a 7-day
  window would make the PSI useful as an alert.

## Public dashboard: Dash on AWS Lambda

A Dash app shows the market, the forecast against HAR and the drift, for anyone, without
an AWS account and without a query per visitor: https://dd022n3lheb5j.cloudfront.net/

![The Model tab: daily skill of LightGBM and HAR, then one day of forecasts](docs/img/dashboard-model.png)

```mermaid
flowchart LR
    emr["EMR Serverless<br/>extract.py"] --> s3[("S3<br/>75 MB Parquet")]
    s3 -- "publish_dashboard.sh<br/>builds the image" --> ecr["ECR<br/>code + data, immutable tag"]
    ecr -. "pulled at deploy" .-> lambda
    visitor(["Visitor"]) --> cf["CloudFront<br/>caches Dash bundles"]
    cf -- "page, layout, callbacks" --> lambda["Lambda<br/>Web Adapter, gunicorn, Dash"]
```

- **An extract, not a database.** `pyspark_scale_lab/dashboard/extract.py` runs on EMR and
  writes one folder per gold snapshot and commit: hourly bars of the year with their
  realized volatility, minute bars and both models' forecasts for the scored month, daily
  skill and PSI (75 MB of Parquet for December). It reuses the features and the label of
  the training set, so the numbers match the monitoring tables.
- **Everything in memory.** The app loads the extract once (under a second, about 600 MB
  on Lambda) and splits it by symbol; a callback only slices memory: 25 to 130 ms, at most 0.4 MB of
  JSON. The year is drawn by day, not by hour: 8,760 candles were 2.1 MB and seven per pixel.
- **Every sentence is computed.** The headlines ("LightGBM beats HAR on 31 of 31 days",
  "14 alert days, 7 of the 8 weekend days") come from the extract, and tests check them.
- **Light and dark themes**, each chosen and contrast-checked, one y-axis per measure,
  a table view with CSV export under each chart, and a layout checked on phone width.
- **Lambda, scaled to zero.** One container image per extract (code, locked dependencies
  and data, immutable tag) behind a function URL, with the AWS Lambda Web Adapter in front
  of gunicorn. Nothing runs between visits; reserved concurrency caps a traffic spike.
  Responses are compressed: plotly.js goes from 4.7 to 1.4 MB. The Terraform is a root of
  its own (`infra/dashboard/`), so the dashboard can stay when the lab is destroyed.
- **CloudFront in front.** A Lambda environment serves one request at a time, and a first
  page load fires about 15 in parallel: without a cache, one visitor started 7 cold
  environments. Dash names its bundles by version, so CloudFront caches them for a year;
  only the page, the layout and the callbacks reach Lambda. Measured: at 1 GB, init took
  3 to 10 s and twice hit Lambda's 10 s init limit (first page 13.2 s); at 2 GB, 2.8 to
  3.5 s (first page 3.3 s, assets 0.35 s once cached).
- **gunicorn and the Lambda freeze.** Lambda freezes the process between requests. On
  thaw, gunicorn saw a worker silent for over its 30 s timeout, killed it and started
  another, which reloaded the extract: every status was 200, but the logs showed
  `WORKER TIMEOUT` and requests after a pause took 2.1 s instead of 0.1 s.
  `--timeout 0` leaves the timeout to Lambda; after the fix, 0.15 s after 45 s idle.
- **The ECR scan** (basic, OS packages only) reports CVEs in the Debian packages of
  `python:3.13-slim` (perl, glibc, util-linux), none in the app. The function runs on a
  read-only filesystem with a role that can only write its logs; the fix is to rebuild on
  a patched base image.

## Measured results

The experiments run on one week (2025-01-06 to 2025-01-12, 145,082,574 trades) or on
January (812,782,836 trades), with a fixed cluster of 4 executors of 4 cores and dynamic
allocation off. Each benchmark alternates its variants within one job, checks that they
return the same rows, and is read from the Spark event log task by task.

### Sort order at write time

The same week written twice, sorted by `(symbol, event_ts)` and in arrival order. Bytes
scanned by Athena:

| Query | Sorted by symbol | Arrival order |
|---|---|---|
| BTCUSDT, one day | 16.8 MB | 57.0 MB |
| BCHUSDT, one week | 59.1 MB | 295.4 MB |
| BTCUSDT, one week | 92.6 MB | 295.4 MB |
| all symbols, one hour | 76.5 MB | 68.6 MB |
| table size | 558.2 MB | 752.0 MB |

Sorting by symbol cuts single-symbol scans by 3 to 5 times and the table by 26 %; it costs
11 % on a time-range query. The silver table keeps the symbol sort.

### Parquet row-group size

The sorted week written three times with `write.parquet.row-group-size-bytes` at 128, 32
and 8 MB:

| | 128 MB (default) | 32 MB | 8 MB |
|---|---|---|---|
| row groups in the 7 daily files | 7 | 20 | 74 |
| Spark read tasks | 7 | 19 | 68 |
| table size | 558.2 MB | 571.7 MB | 622.4 MB |
| BTCUSDT, one day, scanned | 16.8 MB | 19.2 MB | 9.6 MB |
| BCHUSDT, one week, scanned | 59.1 MB | 58.9 MB | 24.3 MB |
| BTCUSDT, one week, scanned | 92.6 MB | 77.1 MB | 55.6 MB |
| all symbols, 2025-01-08 14:00 UTC, scanned | 59.7 MB | 60.6 MB | 65.0 MB |

- A daily file is smaller than 128 MB, so by default it holds a single row group. Spark
  splits a file only at row-group boundaries, so the scan of a week had 7 tasks for 16
  cores.
- At 8 MB, the bytes Athena scans match a row-group-level model computed from the file
  footers exactly (the `symbol` and `quantity` chunks of every row group whose `symbol`
  range contains the symbol). At 128 and 32 MB it scans less than that model, so it also
  skips pages inside a row group.
- The price of 8 MB row groups is 11.5 % more storage and a slower time-range scan. Silver
  keeps the default: the file size, not the row-group setting, is what is small here.

### Broadcast versus sort-merge join

The week joined with `ref.symbols` (20 rows) and aggregated per asset:

| Table | Read tasks | Sort-merge join | Broadcast hash join |
|---|---|---|---|
| silver, first run | 7 | 81.6 s, 72.5 s | 99.0 s, 106.3 s |
| copy, 128 MB row groups | 7 | 64.9 s, 61.8 s | 51.2 s, 52.8 s |
| copy, 8 MB row groups | 68 | 79.2 s, 66.7 s | 38.2 s, 36.7 s |

The first run made the broadcast join look slower. The event log shows a straggler: in
that run one of the four executors processed rows at half the rate of the others, on the
same tasks and bytes. With only 7 large scan tasks, the task that landed on it set the
length of the stage; the sort-merge join's 29 smaller tasks rebalanced around it. On a
healthy cluster the broadcast join wins, and 8 MB row groups make it 28 % faster again,
at the cost of 80 % more CPU in the scan.

The same join found that 84 % of BNBUSDT trades in January 2025 are off today's 0.1 tick
grid, and none are off the 0.01 grid: the tick size changed since. Joining history to
current reference data needs reference rows dated by validity (SCD type 2).

### Shuffle partitions

January de-duplicated on `(symbol, trade_id)` (4.2 to 4.9 GB shuffled):

| `spark.sql.shuffle.partitions` | Run 1 | Run 2 | Shuffle written | Disk spill |
|---|---|---|---|---|
| 16 | 83.8 s | 74.8 s | 4.17 GB | 4.3 to 4.6 GB, reduce side |
| 37 | 84.5 s | 73.2 s | 4.23 GB | 4.2 to 4.3 GB, reduce side |
| 72 | 42.9 s | 42.3 s | 4.34 GB | none |
| 200 | 40.7 s | 40.5 s | 4.58 GB | none |
| 2000 | 56.7 s | 52.9 s | 4.92 GB | 1.37 GB, map side |
| 200, AQE on | 41.6 s | 42.2 s | 4.58 GB | none, 200 partitions kept |
| 2000, AQE on | 54.4 s | 52.9 s | 4.92 GB | 1.37 GB, map side, coalesced to 500 |

- With 37 partitions, each holds about 114 MB of compressed shuffle data but 22 million
  rows, and the de-duplication's hash table holds them uncompressed: almost the whole
  shuffle spills and the job takes twice as long. Compressed shuffle size understates task
  memory by an order of magnitude here.
- With 2000 partitions, every map task sorts and writes 2000 blocks: 80 % more CPU in the
  map stage, 7.5 % more bytes and a map-side spill.
- AQE coalesces partitions after the shuffle is written, so it does not recover the
  map-side cost of a high starting value.
- 72 and 200 run equally fast; 200 is kept for headroom.

### Skewed join

January joined to `ref.symbols` with a forced sort-merge join on `symbol`, 200 partitions:

| Variant | Run 1 | Run 2 | Longest task / median | Shuffle written |
|---|---|---|---|---|
| AQE off | 345.0 s | 364.5 s | 304 s / 10 s | 5.62 GB |
| AQE skew join | 190.7 s | 187.9 s | 94 s / 23 s | 5.62 GB |
| salted, 32 salts | 216.0 s | 214.5 s | 48 s / 12 s | 8.78 GB |

- With 20 keys, only 18 of the 200 partitions get data, and the largest task reads 136
  million rows.
- AQE splits the heavy partitions by compressed bytes, so some partitions with many rows
  but few bytes are not split enough.
- Salting on `trade_id mod 32` (deterministic, so a retried task gets the same rows)
  balances the tasks best, but reading and shuffling the salt adds 56 % to the shuffle.
- The right fix for this join is not to shuffle at all: the reference table has 20 rows,
  and a broadcast join has no skew.

### Partition evolution, days to hours

`REPLACE PARTITION FIELD` switched a copy of silver to `hours(event_ts)` from 2025-01-13 on,
without rewriting the earlier files. The same hour (2025-01-13, 14:00 to 15:00 UTC) scans
90.1 MB under the day spec and 11.5 MB under the hour spec (7.8 times less, the hour's share
of the day's trades). The price is 48 files of 5 MB on average for two days, against about
80 MB per daily file. A day of trades is smaller than one target file, so the day stays the
right partition grain for this volume.

### Small files and maintenance

One day landed as 24 hourly appends, then `rewrite_data_files` (sort strategy) and
`expire_snapshots`:

| | Before | After |
|---|---|---|
| files | 24 (6.1 MB average) | 1 |
| snapshots | 26 | 1 |
| BTCUSDT day, bytes scanned | 46.8 MB | 16.9 MB |
| BTCUSDT day, Athena engine time (median of 3) | 981 ms | 1,573 ms |

A second maintenance run rewrites and deletes nothing. The single file scans less but runs
slower: one 125 MB file gives Athena less parallelism than 24 small ones.

### Still open

- With 128 and 32 MB row groups, the BCHUSDT week reads about 8.4 MB per row group it
  touches, whatever the column chunk size. This is consistent with a minimum read size in
  Athena's Parquet reader, not confirmed.
- The scan of January has 27 tasks with 16 shuffle partitions and 37 from 200 up: Iceberg's
  split planning appears to take `spark.sql.shuffle.partitions` into account, not
  confirmed in its code.
- The training-set plan has one shuffle but sorts each partition 12 times, once per
  window: every window recomputes `cast(minute as long)` under a new alias, so Spark does
  not see the data as already sorted. Ordering all windows by one precomputed column
  brings the plan to a single sort (checked on the local plan); the effect on the EMR
  run time is not measured yet.
- In October, LightGBM has a better MAE but a worse QLIKE than HAR. Per-day errors should
  show whether a few volatile days explain it.

## Running it

Requirements: Linux or WSL, Python 3.13, [uv](https://docs.astral.sh/uv/), Java 17,
AWS CLI v2, Terraform 1.5 or newer.

```bash
uv sync
uv run pytest                                   # local Spark, Hadoop catalog, no AWS needed

terraform -chdir=infra init -backend-config=backend.hcl
terraform -chdir=infra apply

scripts/backfill.sh silver 2025-01 2025-12      # one EMR job per month, stops at the first failure
scripts/submit_emr.sh pipeline/completeness     # trade-id gaps for every symbol and month
scripts/backfill.sh gold 2025-01 2025-12        # gold, then gold_checks, month by month
scripts/fetch_exchange_info.sh                  # prints the snapshot URI for ref
scripts/athena.sh "SELECT count(*) FROM gold.bars_1m"
scripts/submit_emr.sh ml/dataset --output-root s3://<bucket>/ml/datasets   # training set + manifest
```

Training and serving run locally, against an MLflow server and a kind cluster:

```bash
uv run mlflow server --backend-store-uri sqlite:///mlflow/mlflow.db \
  --artifacts-destination mlflow/artifacts --host 127.0.0.1 --port 5000
uv run python -m pyspark_scale_lab.ml.train --dataset data/ml/<dataset id>   # folds, holdout, registry

MLFLOW_TRACKING_URI=http://127.0.0.1:5000 \
  uv run mlflow artifacts download -u models:/volatility-5m@champion -d serving/model
docker build -t volatility-5m:v1 serving/
kind create cluster --name market-lab && kind load docker-image volatility-5m:v1 --name market-lab
# cert-manager, then the kserve-crd and kserve-resources charts with deploymentMode=Standard
kubectl apply -f serving/inferenceservice.yaml
kubectl port-forward svc/volatility-5m-predictor 8080:80   # in another terminal
uv run python serving/check_parity.py --data data/ml/<dataset id>/data/month=2025-12
uv run python serving/load_test.py --data data/ml/<dataset id>/data/month=2025-12
```

Batch scoring and monitoring run on EMR with the published model:

```bash
MODEL_ROOT="$(scripts/publish_model.sh)"   # model, HAR coefficients, drift reference
PYTHON_ENV="$(scripts/build_ml_env.sh)"    # packed venv, built once per requirements
PYTHON_ENV="$PYTHON_ENV" scripts/submit_emr.sh ml/predict --model-root "$MODEL_ROOT" \
  --start 2025-12-01 --end 2025-12-31
PYTHON_ENV="$PYTHON_ENV" scripts/submit_emr.sh ml/monitor --model-root "$MODEL_ROOT" \
  --start 2025-12-01 --end 2025-12-31 --status-uri s3://<bucket>/ml/monitoring/2025-12/status
```

- `submit_emr.sh` takes a module path under `src/pyspark_scale_lab/` (`pipeline/gold`,
  `ml/predict`) and packages `src/` under `code/<git sha>/`, so every run maps to a commit
  (`-dirty` if the working tree has uncommitted changes).
- It runs the module with `--catalog glue`, waits for the end, and prints the duration and
  the billed vCPU-hours and GB-hours.
- `SPARK_CONF` sizes the job, `NAME` labels the run, `PYTHON_ENV` loads the packed venv.

The dashboard: extract on EMR, run locally, then publish to Lambda in two applies (the
repository must exist before the first push, the function needs an image). Commit first:
the image tag is the commit and the snapshot, with `-dirty` if the tree has changes.

```bash
PYTHON_ENV="$PYTHON_ENV" scripts/submit_emr.sh dashboard/extract \
  --output-root s3://<bucket>/dashboard --start 2025-12-01 --end 2025-12-31 --model-version 1
aws s3 sync s3://<bucket>/dashboard/<extract id> data/dashboard/<extract id> --exclude '*_SUCCESS'
uv run python -m dashboard.app                      # http://localhost:8050

cp infra/dashboard/terraform.tfvars.example infra/dashboard/terraform.tfvars   # account id
terraform -chdir=infra/dashboard init -backend-config=../backend.hcl
terraform -chdir=infra/dashboard plan -out=ecr.tfplan        # ECR repository, role, log group
terraform -chdir=infra/dashboard apply ecr.tfplan
scripts/publish_dashboard.sh "$(terraform -chdir=infra/dashboard output -raw repository_url)"
# set image_tag in terraform.tfvars to the printed tag, then:
terraform -chdir=infra/dashboard plan -out=lambda.tfplan     # Lambda, function URL, CloudFront
terraform -chdir=infra/dashboard apply lambda.tfplan
terraform -chdir=infra/dashboard output -raw url
```

A new extract or a code change is a new image: publish, change `image_tag`, plan, apply.
ECR keeps the last three images.

Airflow runs in its own virtual environment, with the same version and constraints as
MWAA. The DAG runs on Airflow workers, while the Spark code runs on EMR with another
Python:

```bash
uv venv .venv-airflow --python 3.12
uv pip install --python .venv-airflow -r airflow/requirements.txt "apache-airflow==3.3.1" pytest \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.3.1/constraints-3.12.txt
(cd airflow && ../.venv-airflow/bin/pytest -q)  # DAG import, task order, rendered templates

terraform -chdir=infra apply -var enable_mwaa=true   # about 35 minutes
scripts/deploy_dags.sh                              # code/<sha>/, code_rev, DAGs, pool "emr"
terraform -chdir=infra apply -var enable_mwaa=false  # removes everything MWAA created
```

## Repository layout

```text
src/pyspark_scale_lab/
  session.py               Spark session, Iceberg catalog (Glue on EMR, Hadoop locally)
  job.py, features.py      shared transformations (bars, vwap, time columns)
  pipeline/
    silver.py              raw CSV to lab.silver.trades, schema migration, MERGE
    gold.py                silver to lab.gold.bars_1m
    ref.py                 exchangeInfo snapshot to lab.ref.symbols
    completeness.py        trade-id gaps per symbol and month
    gold_checks.py         bar invariants and silver to gold reconciliation
    maintenance.py         compaction and snapshot expiry
  ml/
    dataset.py             point-in-time training set for the volatility forecast
    train.py               walk-forward training, HAR reference, MLflow tracking and registry
    model.py               the MLflow model as code (LightGBM booster, prediction)
    predict.py             batch scoring of LightGBM and HAR into lab.gold.predictions
    monitor.py             daily feature drift (PSI) and skill, retraining status
  bench/                   the experiments above: sort, row_groups, join, shuffle, skew,
                           partition_evolution, small_files
  dashboard/extract.py     the dashboard extract, one folder per gold snapshot and commit
dashboard/                 Dash app (data, figures, theme), gunicorn entry, Lambda image
serving/                   MLServer image, KServe InferenceService, parity check, load test
airflow/dags/              market_trades_monthly.py, the monthly DAG
airflow/tests/             DAG tests, run in .venv-airflow
airflow/requirements.txt   MWAA requirements, pinned by the Airflow constraints file
scripts/                   EMR submit, backfill, Athena helper, ingestion, code publishing, DAG deploy
infra/                     Terraform: S3, KMS, Glue, Athena, EMR Serverless, MWAA (mwaa.tf), IAM, budgets
infra/dashboard/           Terraform of its own: ECR, Lambda, function URL, CloudFront
docs/design/               design docs written before the code (ML volatility forecast)
tests/                     pytest on local Spark and a temporary Iceberg warehouse, split like src/
tests/ml/data/             frozen sample of the training set, for the model tests
config/symbols.txt         the 20 symbols, read by Terraform, scripts and Python
```

One package, split by domain: `ml/` imports `pipeline/` and the shared modules, never
the reverse, and `bench/` is imported by nothing. A separate environment exists only
where code runs elsewhere: EMR receives the package as a zip (plus a packed venv for the
model jobs), the serving image and MWAA have their own requirements.

## Quality checks

CI runs on every pull request: `ruff check`, `ruff format --check`, `mypy` (strict),
Bandit, `pytest`, `terraform fmt`, `terraform validate`, Checkov and Gitleaks. The DAG
tests run in a separate job with MWAA's Airflow version and constraints. Pre-commit hooks
run the linters, mypy, Bandit and Gitleaks locally, plus private-key detection and a 1 MB
limit on added files.

Two tests guard the model:

- **Contract.** A model logged by the training code must list the 13 features with their
  types, return one finite, non-negative value per row and refuse a missing column. The
  types the serving clients send (V2 `BYTES`, `INT32`, `FP64`) must match its signature.
  On its first run, this test found that the synthetic test data had the calendar
  features as floats, while the real model declares integers.
- **Frozen sample.** 8,000 real rows, 300 from January to November and 100 from December
  per symbol (810 KB, `scripts/freeze_ml_sample.py`, the source dataset id in the Parquet
  metadata). LightGBM with the v1 settings is retrained in under a second and must pass
  the acceptance rule on December. Over four sampling seeds it scores 19 to 23 % with 18
  to 20 symbols, against 5 % and 15, so the test is not flaky. On small samples HAR can
  score higher than LightGBM: the trees pull ahead with the full 10.5 million rows, so
  the test checks the rule, not the ranking.

Each test was checked to fail on a deliberate error: a client sending a float day of
week, a target without the log, predictions shifted against their rows. IAM policies grant the EMR role access to its own
prefixes and Glue databases only.
