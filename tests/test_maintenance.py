from datetime import UTC, datetime

import pytest
from pyspark.errors import IllegalArgumentException
from pyspark.sql import SparkSession

from pyspark_scale_lab.maintenance import expire_snapshots
from pyspark_scale_lab.silver import create_trades_table, merge_trades, to_silver
from tests.factories import DAY_START_US, SECOND_US, make_trades


def _table_with_two_snapshots(spark: SparkSession, table: str) -> int:
    """Two MERGE commits; return the id of the first snapshot."""
    create_trades_table(spark, table)
    merge_trades(spark, to_silver(make_trades(spark, [("BTCUSDT", 1, DAY_START_US, "100", "1")])), table)
    merge_trades(spark, to_silver(make_trades(spark, [("BTCUSDT", 2, DAY_START_US + SECOND_US, "101", "1")])), table)
    first = spark.table(f"{table}.snapshots").orderBy("committed_at").first()
    assert first is not None
    return int(first["snapshot_id"])


def test_time_travel_reads_the_table_as_it_was(spark: SparkSession) -> None:
    table = "lab.test.time_travel"
    first = _table_with_two_snapshots(spark, table)

    assert spark.sql(f"SELECT * FROM {table} VERSION AS OF {first}").count() == 1
    assert spark.table(table).count() == 2


def test_expire_keeps_last_snapshot_and_drops_old_versions(spark: SparkSession) -> None:
    table = "lab.test.expire"
    first = _table_with_two_snapshots(spark, table)

    deleted = expire_snapshots(spark, table, older_than=datetime.now(UTC), retain_last=1)

    assert spark.table(f"{table}.snapshots").count() == 1
    assert deleted["deleted_data_files_count"] == 0  # insert-only: old files are still in the current snapshot
    with pytest.raises(IllegalArgumentException):
        spark.sql(f"SELECT * FROM {table} VERSION AS OF {first}").collect()
