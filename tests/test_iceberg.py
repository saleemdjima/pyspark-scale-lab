"""Spark session with an Iceberg catalog named lab."""

from pyspark.sql import SparkSession


def test_iceberg_table_round_trip_creates_one_snapshot(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.smoke")
    spark.sql("CREATE TABLE lab.smoke.round_trip (id BIGINT) USING iceberg")
    spark.sql("INSERT INTO lab.smoke.round_trip VALUES (1), (2)")

    assert spark.table("lab.smoke.round_trip").count() == 2
    assert spark.table("lab.smoke.round_trip.snapshots").count() == 1
