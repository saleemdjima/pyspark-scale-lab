"""The DAG parses, its tasks run in pipeline order, and its templates render the right month."""

import importlib.util
import json
from itertools import pairwise
from pathlib import Path
from typing import Any

import pendulum
import pytest

DAG_FILE = Path(__file__).parents[1] / "dags" / "market_trades_monthly.py"
# The Spark package the EMR tasks run, in this repository.
PACKAGE = Path(__file__).parents[2] / "src" / "pyspark_scale_lab"

# The March 2025 run, with fake Airflow Variables.
CONTEXT = {
    "data_interval_start": pendulum.datetime(2025, 3, 1, tz="UTC"),
    "data_interval_end": pendulum.datetime(2025, 4, 1, tz="UTC"),
    "var": {
        "value": {
            "lab_bucket": "bucket",
            "code_rev": "abc1234",
            "emr_application_id": "app",
            "emr_execution_role_arn": "role",
            "iceberg_warehouse": "s3://bucket/warehouse",
            "model_root": "s3://bucket/ml/models/volatility-5m/v1",
            "ml_env_uri": "s3://bucket/ml/envs/ml-env-abc.tar.gz",
        }
    },
}


@pytest.fixture(scope="module")
def dag() -> Any:
    spec = importlib.util.spec_from_file_location("market_trades_monthly", DAG_FILE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.dag


def test_tasks_run_in_pipeline_order(dag: Any) -> None:
    order = [
        "raw_month_ready",
        "silver",
        "completeness",
        "gold",
        "gold_checks",
        "ml_predict",
        "ml_monitor",
        "retrain_needed",
        "ml_dataset",
    ]
    for upstream, downstream in pairwise(order):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}


def test_loads_retry_and_checks_do_not(dag: Any) -> None:
    emr = [t for t in dag.tasks if t.task_id not in ("raw_month_ready", "retrain_needed")]
    retries = {t.task_id: t.retries for t in emr}
    assert retries == {
        "silver": 2,
        "completeness": 0,
        "gold": 2,
        "gold_checks": 0,
        "ml_predict": 2,
        "ml_monitor": 2,
        "ml_dataset": 2,
    }
    assert all(t.owner == "data-platform" for t in dag.tasks)
    assert all(t.pool == "emr" for t in emr)


def test_templates_render_the_month(dag: Any) -> None:
    gold = dag.get_task("gold")
    driver = gold.render_template(gold.job_driver, CONTEXT)["sparkSubmit"]
    assert driver["entryPoint"] == "s3://bucket/code/abc1234/entry/pipeline/gold.py"
    assert driver["entryPointArguments"][-4:] == ["--start", "2025-03-01", "--end", "2025-03-31"]

    sensor = dag.get_task("raw_month_ready")
    keys = sensor.render_template(sensor.bucket_key, CONTEXT)
    assert len(keys) == 20
    assert keys[0] == "raw/monthly/BTCUSDT/BTCUSDT-trades-2025-03.csv"


def test_only_the_model_jobs_get_the_packed_env(dag: Any) -> None:
    def params(task_id: str) -> str:
        task = dag.get_task(task_id)
        return str(task.render_template(task.job_driver, CONTEXT)["sparkSubmit"]["sparkSubmitParameters"])

    assert "--conf spark.archives=s3://bucket/ml/envs/ml-env-abc.tar.gz#environment" in params("ml_predict")
    assert "PYSPARK_PYTHON=./environment/bin/python" in params("ml_monitor")
    assert "spark.archives" not in params("gold")
    assert "PYSPARK_PYTHON=/usr/bin/python3.13" in params("ml_dataset")

    monitor = dag.get_task("ml_monitor")
    args = monitor.render_template(monitor.job_driver, CONTEXT)["sparkSubmit"]["entryPointArguments"]
    assert args[-8:] == [
        "--model-root",
        "s3://bucket/ml/models/volatility-5m/v1",
        "--start",
        "2025-03-01",
        "--end",
        "2025-03-31",
        "--status-uri",
        "s3://bucket/ml/monitoring/2025-03/status",
    ]


@pytest.mark.parametrize("needed", [True, False])
def test_retrain_check_reads_the_monitor_status(dag: Any, monkeypatch: pytest.MonkeyPatch, needed: bool) -> None:
    check = dag.get_task("retrain_needed").python_callable

    class FakeS3:
        def list_keys(self, bucket: str, prefix: str) -> list[str]:
            return [f"{prefix}/_SUCCESS", f"{prefix}/part-00000-abc.txt"]

        def read_key(self, key: str, bucket: str) -> str:
            assert key.endswith("part-00000-abc.txt")
            return json.dumps({"retrain_needed": needed})

    monkeypatch.setitem(check.__globals__, "S3Hook", FakeS3)
    assert check("bucket", "ml/monitoring/2025-03/status") is needed


def test_every_emr_task_runs_a_module_that_publish_code_uploads(dag: Any) -> None:
    # publish_code.sh uploads an entry file for each module with a __main__ guard, under the same path.
    for task in dag.tasks:
        if not hasattr(task, "job_driver"):
            continue
        entry = task.render_template(task.job_driver, CONTEXT)["sparkSubmit"]["entryPoint"]
        module = PACKAGE / entry.split("/entry/", 1)[1]
        assert module.is_file(), f"{task.task_id}: no {module}"
        assert 'if __name__ == "__main__":' in module.read_text(), f"{task.task_id}: {module} is not runnable"
