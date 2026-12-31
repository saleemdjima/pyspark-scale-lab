"""Send real December rows to the server and check it predicts exactly like the MLflow model."""

import argparse
import json
import urllib.request
from typing import Any

import mlflow
import numpy as np
import pandas as pd

from pyspark_scale_lab.ml_dataset import FEATURE_COLUMNS

# V2 inference protocol datatypes; every other feature is FP64.
DATATYPES = {"symbol": "BYTES", "minute_of_day": "INT32", "day_of_week": "INT32"}


def v2_payload(df: pd.DataFrame) -> dict[str, Any]:
    """One named input per column; content_type "pd" makes MLServer rebuild a DataFrame."""
    return {
        "parameters": {"content_type": "pd"},
        "inputs": [
            {"name": c, "shape": [len(df)], "datatype": DATATYPES.get(c, "FP64"), "data": df[c].tolist()}
            for c in FEATURE_COLUMNS
        ],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", required=True, help="a month of the dataset, e.g. .../data/month=2025-12")
    parser.add_argument("--model", default="serving/model")
    parser.add_argument("--url", default="http://127.0.0.1:8080/v2/models/volatility-5m/infer")
    parser.add_argument("--rows", type=int, default=50)
    args = parser.parse_args()

    df = pd.read_parquet(args.data).sample(args.rows, random_state=1)[FEATURE_COLUMNS].astype({"symbol": str})
    body = json.dumps(v2_payload(df)).encode()
    request = urllib.request.Request(args.url, body, {"Content-Type": "application/json"})
    served = np.asarray(json.load(urllib.request.urlopen(request))["outputs"][0]["data"])  # noqa: S310
    local = mlflow.pyfunc.load_model(args.model).predict(df)
    diff = float(np.max(np.abs(served - local)))
    print(json.dumps({"rows": len(df), "max_abs_diff": diff, "identical": bool(np.array_equal(served, local))}))
    if diff != 0.0:
        raise SystemExit("served predictions differ from the MLflow model")


if __name__ == "__main__":
    main()
