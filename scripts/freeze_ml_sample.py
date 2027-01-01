"""Freeze a small, real sample of the training set for the CI regression test (tests/ml/test_frozen.py).

Usage: uv run python scripts/freeze_ml_sample.py data/ml/<dataset id>
Deterministic: the same dataset gives the same file. The dataset id is stored in the Parquet metadata.
"""

import argparse
import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from pyspark_scale_lab.ml.dataset import OUTPUT_COLUMNS
from pyspark_scale_lab.ml.train import HOLDOUT, load_dataset

OUTPUT = Path("tests/ml/data/rv5m_frozen.parquet")
# Per symbol: enough rows for LightGBM to pass the acceptance rule with a margin, under the 1 MB pre-commit limit.
TRAIN_ROWS, HOLDOUT_ROWS, SEED = 300, 100, 7


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path, help="a local copy of ml/datasets/<dataset id>")
    args = parser.parse_args()

    df, manifest = load_dataset(args.dataset)
    holdout = df["month"] == HOLDOUT[1]
    sample = pd.concat(
        [
            df[~holdout].groupby("symbol", observed=True).sample(TRAIN_ROWS, random_state=SEED),
            df[holdout].groupby("symbol", observed=True).sample(HOLDOUT_ROWS, random_state=SEED),
        ]
    )[[*OUTPUT_COLUMNS, "month"]].reset_index(drop=True)

    table = pa.Table.from_pandas(sample, preserve_index=False)
    source = {
        "dataset_id": manifest["dataset_id"],
        "train_rows": TRAIN_ROWS,
        "holdout_rows": HOLDOUT_ROWS,
        "seed": SEED,
    }
    table = table.replace_schema_metadata(
        {**(table.schema.metadata or {}), b"frozen_from": json.dumps(source).encode()}
    )
    pq.write_table(table, OUTPUT, compression="zstd")
    print(json.dumps({**source, "rows": len(sample), "bytes": OUTPUT.stat().st_size}))


if __name__ == "__main__":
    main()
