"""Load test of the V2 endpoint: throughput and latency percentiles, by batch size and concurrency."""

import argparse
import json
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd

from pyspark_scale_lab.ml_dataset import FEATURE_COLUMNS

# V2 inference protocol datatypes; every other feature is FP64.
DATATYPES = {"symbol": "BYTES", "minute_of_day": "INT32", "day_of_week": "INT32"}


def v2_body(df: pd.DataFrame) -> bytes:
    """One named input per column; content_type "pd" makes MLServer rebuild a DataFrame."""
    payload = {
        "parameters": {"content_type": "pd"},
        "inputs": [
            {"name": c, "shape": [len(df)], "datatype": DATATYPES.get(c, "FP64"), "data": df[c].tolist()}
            for c in FEATURE_COLUMNS
        ],
    }
    return json.dumps(payload).encode()


def timed_call(url: str, body: bytes) -> float:
    """Wall-clock seconds for one request; fails loudly on a non-200 answer."""
    request = urllib.request.Request(url, body, {"Content-Type": "application/json"})
    start = time.perf_counter()
    with urllib.request.urlopen(request) as response:  # noqa: S310
        response.read()
    return time.perf_counter() - start


def run(url: str, body: bytes, concurrency: int, requests: int) -> dict[str, float]:
    """Send `requests` calls with `concurrency` in flight; latencies in ms, throughput in requests/s."""
    for _ in range(5):  # warm-up, not measured
        timed_call(url, body)
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        latencies = np.array(list(pool.map(lambda _: timed_call(url, body), range(requests)))) * 1000
    elapsed = time.perf_counter() - start
    return {
        "requests_per_s": round(requests / elapsed, 1),
        "p50_ms": round(float(np.percentile(latencies, 50)), 1),
        "p95_ms": round(float(np.percentile(latencies, 95)), 1),
        "p99_ms": round(float(np.percentile(latencies, 99)), 1),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", required=True, help="a month of the dataset, e.g. .../data/month=2025-12")
    parser.add_argument("--url", default="http://127.0.0.1:8080/v2/models/volatility-5m/infer")
    parser.add_argument("--requests", type=int, default=500)
    args = parser.parse_args()

    rows = pd.read_parquet(args.data).sample(1000, random_state=2)[FEATURE_COLUMNS].astype({"symbol": str})
    for batch in (1, 100):
        body = v2_body(rows.head(batch))
        for concurrency in (1, 4, 16):
            result = run(args.url, body, concurrency, args.requests)
            print(json.dumps({"batch": batch, "concurrency": concurrency, **result}))


if __name__ == "__main__":
    main()
