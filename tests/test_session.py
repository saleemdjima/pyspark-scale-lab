from pyspark_scale_lab.session import ICEBERG_PACKAGE, catalog_conf


def test_hadoop_catalog_downloads_the_runtime() -> None:
    conf = catalog_conf("hadoop", "file:///tmp/wh")
    assert conf["spark.sql.catalog.lab.type"] == "hadoop"
    assert conf["spark.jars.packages"] == ICEBERG_PACKAGE
    assert "spark.sql.catalog.lab.io-impl" not in conf


def test_glue_catalog_uses_s3fileio_and_the_emr_runtime() -> None:
    conf = catalog_conf("glue", "s3://bucket/wh")
    assert conf["spark.sql.catalog.lab.type"] == "glue"
    assert conf["spark.sql.catalog.lab.io-impl"] == "org.apache.iceberg.aws.s3.S3FileIO"
    assert "spark.jars.packages" not in conf
