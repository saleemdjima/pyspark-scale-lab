import json
import math
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pyspark_scale_lab.job import build_bars
from pyspark_scale_lab.ml.dataset import (
    FEATURE_COLUMNS,
    LABEL,
    OUTPUT_COLUMNS,
    add_calendar,
    add_label,
    add_range,
    add_volume_ratio,
    build_dataset,
    build_features,
    clean_returns,
    keep_complete,
    latest_snapshot_id,
)
from pyspark_scale_lab.pipeline.gold import create_bars_table
from tests.factories import DAY_START_US, SECOND_US, make_trades

MINUTE_US = 60 * SECOND_US


def bars_at(spark: SparkSession, prices: dict[int, str], quantities: dict[int, str] | None = None) -> DataFrame:
    """One BTCUSDT trade per listed minute of 2025-01-01 (a Wednesday), aggregated to bars."""
    quantities = quantities or {}
    rows = [
        ("BTCUSDT", i, DAY_START_US + m * MINUTE_US, price, quantities.get(m, "1"))
        for i, (m, price) in enumerate(sorted(prices.items()))
    ]
    return build_bars(make_trades(spark, rows))


def by_minute(df: DataFrame, *cols: str) -> list[tuple]:
    """Selected columns keyed by minute of the day, in time order."""
    rows = df.withColumn("m", F.hour("minute") * 60 + F.minute("minute")).orderBy("m").collect()
    return [tuple(r[c] for c in ("m", *cols)) for r in rows]


def test_return_is_null_after_a_gap(spark: SparkSession) -> None:
    rows = by_minute(clean_returns(bars_at(spark, {0: "100", 1: "110", 5: "121"})), "ret_1m")

    assert rows[0] == (0, None)  # first bar: no previous close
    assert rows[1][1] == pytest.approx(0.10)
    assert rows[2] == (5, None)  # minutes 2-4 missing: not a 1-minute return


def test_label_is_realized_vol_of_the_next_five_minutes(spark: SparkSession) -> None:
    bars = bars_at(spark, {0: "100", 1: "110", 2: "99", 3: "99", 4: "108.9", 5: "108.9"})
    first = by_minute(add_label(clean_returns(bars)), LABEL, "n_future_returns")[0]

    assert first[1] == pytest.approx(math.sqrt(0.03))
    assert first[2] == 5


def test_rows_need_bars_from_t_minus_1_to_t_plus_5(spark: SparkSession) -> None:
    minutes = [*range(0, 8), *range(9, 16)]  # minute 8 missing
    kept = keep_complete(build_features(bars_at(spark, dict.fromkeys(minutes, "100"))))

    assert [r[0] for r in by_minute(kept)] == [1, 2, 10]


def test_volume_ratio_and_range(spark: SparkSession) -> None:
    prices = {0: "100", 6: "100", 7: "100", 8: "100", 9: "100", 10: "110"}
    bars = add_range(add_volume_ratio(bars_at(spark, prices, quantities={0: "10"})))
    last = by_minute(bars, "volume_ratio_5m_60m", "range_5m")[-1]

    assert last[1] == pytest.approx(4.0)  # 5 / (15 / 12)
    assert last[2] == pytest.approx(1 / 11)  # (110 - 100) / 110


def test_calendar_is_utc_and_monday_based(spark: SparkSession) -> None:
    row = by_minute(add_calendar(bars_at(spark, {10: "100"})), "minute_of_day", "day_of_week")[0]

    assert row[1:] == (10, 2)  # 00:10 on a Wednesday


def test_features_never_look_ahead(spark: SparkSession) -> None:
    prices = {m: str(100 + m) for m in range(21)}
    shocked = {**prices, 15: str(2 * (100 + 15))}
    base = by_minute(build_features(bars_at(spark, prices)), *FEATURE_COLUMNS, LABEL)
    moved = by_minute(build_features(bars_at(spark, shocked)), *FEATURE_COLUMNS, LABEL)

    # Every feature before minute 15 is unchanged
    # only labels that cover minute 15 move.
    assert [r[:-1] for r in base[:15]] == [r[:-1] for r in moved[:15]]
    assert [m for (m, *_, b), (_, *_, s) in zip(base[:15], moved[:15], strict=True) if b != s] == [10, 11, 12, 13, 14]


def test_latest_snapshot_follows_the_current_table_state(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.ml_test")
    spark.sql("CREATE TABLE lab.ml_test.snap (id BIGINT) USING iceberg")
    spark.sql("INSERT INTO lab.ml_test.snap VALUES (1)")
    first = latest_snapshot_id(spark, "lab.ml_test.snap")
    spark.sql("INSERT INTO lab.ml_test.snap VALUES (2)")

    assert latest_snapshot_id(spark, "lab.ml_test.snap") != first
    assert spark.read.option("snapshot-id", first).table("lab.ml_test.snap").count() == 1


def test_build_dataset_writes_data_and_manifest(spark: SparkSession, tmp_path: Path) -> None:
    table = "lab.ml_test.bars_1m"
    create_bars_table(spark, table)
    minutes = [*range(0, 8), *range(9, 16)]
    bars_at(spark, dict.fromkeys(minutes, "100")).drop("trade_date").writeTo(table).append()

    manifest = build_dataset(spark, table, f"file://{tmp_path}", "abc1234")

    assert manifest["dataset_id"] == f"rv5m_{manifest['gold_snapshot_id']}_abc1234"
    assert (manifest["rows_kept"], manifest["rows_dropped"]) == (3, 12)
    assert manifest["by_month"] == {"2025-01": {"kept": 3, "dropped": 12}}
    data = spark.read.parquet(f"file://{tmp_path}/{manifest['dataset_id']}/data")
    assert data.count() == 3
    assert set(OUTPUT_COLUMNS) <= set(data.columns)
    written = spark.read.text(f"file://{tmp_path}/{manifest['dataset_id']}/manifest").first()["value"]
    assert json.loads(written) == manifest
