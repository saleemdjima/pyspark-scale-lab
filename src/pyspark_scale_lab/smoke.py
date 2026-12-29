"""Smoke test: print runtime versions and prove the Iceberg catalog is reachable."""

import argparse
import sys

from pyspark.sql import SparkSession

from pyspark_scale_lab.session import build_spark


def iceberg_version(spark: SparkSession) -> str:
    """Iceberg version actually loaded in the JVM, whatever jar provided it."""
    jvm = spark.sparkContext._jvm
    if jvm is None:
        raise RuntimeError("no JVM gateway")
    return str(jvm.org.apache.iceberg.IcebergBuild.version())


def main() -> None:
    parser = argparse.ArgumentParser(description="Print versions and list silver tables.")
    parser.add_argument("--catalog", choices=["hadoop", "glue"], default="hadoop")
    parser.add_argument("--warehouse", required=True)
    args = parser.parse_args()

    local = args.catalog == "hadoop"
    spark = build_spark("smoke", args.warehouse, catalog=args.catalog, master="local[1]" if local else None)
    print(f"python={sys.version.split()[0]} spark={spark.version} iceberg={iceberg_version(spark)}")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.silver")
    spark.sql("SHOW TABLES IN lab.silver").show()
    spark.stop()


if __name__ == "__main__":
    main()
