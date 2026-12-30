"""The DAG parses, its tasks run in pipeline order, and its templates render the right month."""

import importlib.util
from itertools import pairwise
from pathlib import Path
from typing import Any

import pendulum
import pytest

DAG_FILE = Path(__file__).parents[1] / "dags" / "market_trades_monthly.py"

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
    order = ["raw_month_ready", "silver", "completeness", "gold", "gold_checks"]
    for upstream, downstream in pairwise(order):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}


def test_loads_retry_and_checks_do_not(dag: Any) -> None:
    retries = {t.task_id: t.retries for t in dag.tasks if t.task_id != "raw_month_ready"}
    assert retries == {"silver": 2, "completeness": 0, "gold": 2, "gold_checks": 0}
    assert all(t.owner == "data-platform" for t in dag.tasks)
    assert all(t.pool == "emr" for t in dag.tasks if t.task_id != "raw_month_ready")


def test_templates_render_the_month(dag: Any) -> None:
    gold = dag.get_task("gold")
    driver = gold.render_template(gold.job_driver, CONTEXT)["sparkSubmit"]
    assert driver["entryPoint"] == "s3://bucket/code/abc1234/entry/gold.py"
    assert driver["entryPointArguments"][-4:] == ["--start", "2025-03-01", "--end", "2025-03-31"]

    sensor = dag.get_task("raw_month_ready")
    keys = sensor.render_template(sensor.bucket_key, CONTEXT)
    assert len(keys) == 20
    assert keys[0] == "raw/monthly/BTCUSDT/BTCUSDT-trades-2025-03.csv"
