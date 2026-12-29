from typing import Literal

from pyspark.sql import SparkSession

# Spark 4.0, Scala 2.13, Iceberg 1.10.1
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1"


def catalog_conf(catalog: Literal["hadoop", "glue"], warehouse: str) -> dict[str, str]:
    """Spark settings for the Iceberg catalog `lab`: files locally, Glue on AWS."""
    conf = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lab": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lab.type": catalog,
        "spark.sql.catalog.lab.warehouse": warehouse,
        "spark.sql.session.timeZone": "UTC",
    }
    if catalog == "hadoop":
        # Local only: EMR ships its own Iceberg runtime, passed with spark.jars at submit time.
        conf["spark.jars.packages"] = ICEBERG_PACKAGE
    else:
        conf["spark.sql.catalog.lab.io-impl"] = "org.apache.iceberg.aws.s3.S3FileIO"
    return conf


def build_spark(
    app_name: str,
    warehouse: str,
    master: str | None = None,
    extra_conf: dict[str, str] | None = None,
    catalog: Literal["hadoop", "glue"] = "hadoop",
) -> SparkSession:
    """Session with Iceberg SQL extensions and the catalog `lab`."""
    builder = SparkSession.builder.appName(app_name)
    # Startup-only settings (memory, UI...) must be set before getOrCreate.
    for key, value in {**catalog_conf(catalog, warehouse), **(extra_conf or {})}.items():
        builder = builder.config(key, value)
    if master:
        builder = builder.master(master)
    return builder.getOrCreate()
