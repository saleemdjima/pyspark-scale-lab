"""Iceberg table maintenance: snapshot expiry."""

from datetime import UTC, datetime

from pyspark.sql import SparkSession


def expire_snapshots(spark: SparkSession, table: str, older_than: datetime, retain_last: int = 1) -> dict[str, int]:
    """Drop snapshots older than `older_than`, keep at least `retain_last`; return what was deleted."""
    if older_than.tzinfo is None:
        raise ValueError("older_than must be timezone-aware")
    # Microseconds kept: truncating to the second can put the cutoff before snapshots of the same second.
    cutoff = older_than.astimezone(UTC).replace(tzinfo=None).isoformat(sep=" ")
    catalog, name = table.split(".", 1)
    row = spark.sql(f"""
        CALL {catalog}.system.expire_snapshots(
            table => '{name}',
            older_than => TIMESTAMP '{cutoff}',
            retain_last => {retain_last}
        )
    """).first()
    if row is None:
        raise RuntimeError(f"expire_snapshots returned no result for {table}")
    return row.asDict()


def compact(spark: SparkSession, table: str, target_file_mb: int = 128, strategy: str = "sort") -> dict[str, int]:
    """Rewrite small files into files near the target size; `sort` keeps the table's sort order."""
    catalog, name = table.split(".", 1)
    target_bytes = target_file_mb * 1024 * 1024
    # min-input-files defaults to 5: lowered so a partition with 2+ small files is rewritten.
    row = spark.sql(f"""
        CALL {catalog}.system.rewrite_data_files(
            table => '{name}',
            strategy => '{strategy}',
            options => map('target-file-size-bytes', '{target_bytes}', 'min-input-files', '2')
        )
    """).first()
    if row is None:
        raise RuntimeError(f"rewrite_data_files returned no result for {table}")
    return row.asDict()
