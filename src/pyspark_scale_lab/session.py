from pyspark.sql import SparkSession

# Spark 4.0, Scala 2.13, Iceberg 1.12.0
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.12.0"


def build_spark(
    app_name: str, warehouse: str, master: str | None = None, extra_conf: dict[str, str] | None = None
) -> SparkSession:
    """Session with Iceberg SQL extensions and a file-based catalog `lab` rooted at `warehouse`."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", ICEBERG_PACKAGE)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lab.type", "hadoop")
        .config("spark.sql.catalog.lab.warehouse", warehouse)
        .config("spark.sql.session.timeZone", "UTC")
    )
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    if master:
        builder = builder.master(master)
    return builder.getOrCreate()
