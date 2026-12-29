"""Iceberg table maintenance: snapshot expiry."""

from datetime import datetime

from pyspark.sql import SparkSession


def expire_snapshots(spark: SparkSession, table: str, older_than: datetime, retain_last: int = 1) -> dict[str, int]:
    """Drop snapshots older than `older_than` (UTC), keep at least `retain_last`; return what was deleted."""
    catalog, name = table.split(".", 1)
    row = spark.sql(f"""
        CALL {catalog}.system.expire_snapshots(
            table => '{name}',
            older_than => TIMESTAMP '{older_than:%Y-%m-%d %H:%M:%S}',
            retain_last => {retain_last}
        )
    """).first()
    if row is None:
        raise RuntimeError(f"expire_snapshots returned no result for {table}")
    return row.asDict()
