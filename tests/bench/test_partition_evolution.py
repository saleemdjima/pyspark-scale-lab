from datetime import date

from pyspark.sql import SparkSession

from pyspark_scale_lab.bench.partition_evolution import evolve_to_hourly, in_window
from pyspark_scale_lab.bench.sort import copy_window
from pyspark_scale_lab.pipeline.silver import create_trades_table, merge_trades, to_silver
from tests.factories import DAY_START_US, SECOND_US, make_trades

DAY_US = 86_400 * SECOND_US


def test_old_files_keep_their_spec_and_all_rows_stay_readable(spark: SparkSession) -> None:
    source, target = "lab.evo.source", "lab.evo.target"
    create_trades_table(spark, source)
    rows = [
        ("BTCUSDT", 1, DAY_START_US, "100", "1"),
        ("BTCUSDT", 2, DAY_START_US + DAY_US, "101", "1"),
        ("BTCUSDT", 3, DAY_START_US + DAY_US + 3600 * SECOND_US, "102", "1"),
    ]
    merge_trades(spark, to_silver(make_trades(spark, rows)), source)

    copy_window(spark, source, target, "symbol, event_ts", date(2025, 1, 1), date(2025, 1, 2))
    evolve_to_hourly(spark, target)
    spark.table(source).where(in_window(date(2025, 1, 2), date(2025, 1, 3))).writeTo(target).append()

    specs = {
        r.spec_id: r.files
        for r in spark.sql(f"SELECT spec_id, count(*) AS files FROM {target}.files GROUP BY spec_id").collect()
    }
    ids = sorted(r.trade_id for r in spark.table(target).collect())
    assert specs == {0: 1, 1: 2}  # day 1: one daily file; day 2: one file per hour
    assert ids == [1, 2, 3]
