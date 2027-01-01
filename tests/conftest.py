from collections.abc import Iterator
from pathlib import Path

import mlflow
import pytest
from pyspark.sql import SparkSession

from pyspark_scale_lab.ml.train import MODEL_NAME
from pyspark_scale_lab.session import build_spark


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    warehouse = tmp_path_factory.mktemp("warehouse")
    session = build_spark("tests", f"file://{warehouse}", master="local[1]")
    session.conf.set("spark.sql.shuffle.partitions", "1")
    yield session
    session.stop()


@pytest.fixture
def tracking(tmp_path: Path) -> Path:
    """Tracking database and artifacts both under tmp_path; by default artifacts would land in ./mlruns."""
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/mlflow.db")
    mlflow.create_experiment(MODEL_NAME, artifact_location=(tmp_path / "artifacts").as_uri())
    return tmp_path
