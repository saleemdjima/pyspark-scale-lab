"""Monthly pipeline: raw CSVs to silver and gold, then the model's predictions, its monitoring and, when needed,
a new training set. Training itself stays manual: the MLflow server is not reachable from MWAA."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.emr import EmrServerlessStartJobOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

# config/symbols.txt, linked next to this file and copied with the DAGs.
SYMBOLS = [
    line.strip()
    for line in Path(__file__).with_name("symbols.txt").read_text().splitlines()
    if line.strip() and not line.startswith("#")
]

# Rendered at run time, so parsing the DAG never reads the metadata database.
BUCKET = "{{ var.value.lab_bucket }}"
CODE = "s3://{{ var.value.lab_bucket }}/code/{{ var.value.code_rev }}"
MONTH = "{{ data_interval_start.strftime('%Y-%m') }}"
FIRST_DAY = "{{ data_interval_start.strftime('%Y-%m-%d') }}"
LAST_DAY = "{{ data_interval_end.subtract(days=1).strftime('%Y-%m-%d') }}"

# The published model and its Python env (scripts/publish_model.sh, scripts/build_ml_env.sh).
MODEL_ROOT = "{{ var.value.model_root }}"
STATUS = f"ml/monitoring/{MONTH}/status"


def spark_params(python: str, archives: str = "") -> str:
    return " ".join(
        [
            f"--py-files {CODE}/pyspark_scale_lab.zip",
            "--conf spark.jars=/usr/share/aws/iceberg/lib/iceberg-spark4-runtime.jar",
            *([archives] if archives else []),
            f"--conf spark.emr-serverless.driverEnv.PYSPARK_PYTHON={python}",
            f"--conf spark.emr-serverless.driverEnv.PYSPARK_DRIVER_PYTHON={python}",
            f"--conf spark.executorEnv.PYSPARK_PYTHON={python}",
            "--conf spark.driver.cores=4 --conf spark.driver.memory=12g",
            "--conf spark.executor.cores=4 --conf spark.executor.memory=12g",
            "--conf spark.dynamicAllocation.initialExecutors=8 --conf spark.dynamicAllocation.maxExecutors=15",
        ]
    )


# The image's Python 3.13 for the pipeline; the packed venv, unpacked as ./environment, for jobs that load the model.
SPARK_PARAMS = spark_params("/usr/bin/python3.13")
ML_ENV = "--conf spark.archives={{ var.value.ml_env_uri }}#environment"
ML_SPARK_PARAMS = spark_params("./environment/bin/python", ML_ENV)

# Loads are idempotent, so a retry is safe; a failed check would fail again, so it is not retried.
LOAD_RETRIES = {"retries": 2, "retry_delay": timedelta(minutes=5), "retry_exponential_backoff": True}
CHECK_RETRIES = {"retries": 0}


def spark_job(
    task_id: str, module: str, args: list[str], retries: dict[str, object], params: str = SPARK_PARAMS
) -> EmrServerlessStartJobOperator:
    """One EMR Serverless run of a pyspark_scale_lab module, from the code published for code_rev."""
    return EmrServerlessStartJobOperator(
        task_id=task_id,
        application_id="{{ var.value.emr_application_id }}",
        execution_role_arn="{{ var.value.emr_execution_role_arn }}",
        name=f"{task_id}-{MONTH}",
        job_driver={
            "sparkSubmit": {
                "entryPoint": f"{CODE}/entry/{module}.py",
                "entryPointArguments": ["--catalog", "glue", "--warehouse", "{{ var.value.iceberg_warehouse }}", *args],
                "sparkSubmitParameters": params,
            }
        },
        configuration_overrides={
            "monitoringConfiguration": {"s3MonitoringConfiguration": {"logUri": f"s3://{BUCKET}/runs/logs/"}}
        },
        # The triggerer polls the run, so no worker slot is held while Spark works.
        deferrable=True,
        waiter_delay=30,
        waiter_max_attempts=90,
        execution_timeout=timedelta(minutes=50),
        # One slot: one job takes the vCPU quota, and concurrent MERGE commits conflict.
        pool="emr",
        **retries,
    )


def retrain_needed(bucket: str, prefix: str) -> bool:
    """Read the status written by ml_monitor; False skips the new training set."""
    s3 = S3Hook()
    key = next(k for k in s3.list_keys(bucket, prefix=prefix) or [] if k.rsplit("/", 1)[-1].startswith("part-"))
    return bool(json.loads(s3.read_key(key, bucket))["retrain_needed"])


with DAG(
    dag_id="market_trades_monthly",
    # Interval [1st of the month, 1st of the next)
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-platform"},
    tags=["spark", "emr", "iceberg"],
) as dag:
    raw_ready = S3KeySensor(
        task_id="raw_month_ready",
        bucket_name=BUCKET,
        bucket_key=[f"raw/monthly/{s}/{s}-trades-{MONTH}.csv" for s in SYMBOLS],
        mode="reschedule",
        poke_interval=3600,
        timeout=3 * 24 * 3600,
    )
    silver = spark_job("silver", "silver", ["--input", f"s3://{BUCKET}/raw/monthly/*/*-{MONTH}.csv"], LOAD_RETRIES)
    completeness = spark_job("completeness", "completeness", [], CHECK_RETRIES)
    gold = spark_job("gold", "gold", ["--start", FIRST_DAY, "--end", LAST_DAY], LOAD_RETRIES)
    gold_checks = spark_job("gold_checks", "gold_checks", ["--start", FIRST_DAY, "--end", LAST_DAY], CHECK_RETRIES)

    period = ["--model-root", MODEL_ROOT, "--start", FIRST_DAY, "--end", LAST_DAY]
    predict = spark_job("ml_predict", "ml_predict", period, LOAD_RETRIES, ML_SPARK_PARAMS)
    monitor = spark_job(
        "ml_monitor", "ml_monitor", [*period, "--status-uri", f"s3://{BUCKET}/{STATUS}"], LOAD_RETRIES, ML_SPARK_PARAMS
    )
    check = ShortCircuitOperator(
        task_id="retrain_needed", python_callable=retrain_needed, op_kwargs={"bucket": BUCKET, "prefix": STATUS}
    )
    dataset = spark_job("ml_dataset", "ml_dataset", ["--output-root", f"s3://{BUCKET}/ml/datasets"], LOAD_RETRIES)

    raw_ready >> silver >> completeness >> gold >> gold_checks >> predict >> monitor >> check >> dataset
