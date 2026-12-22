"""Local Spark/Delta runtime. No Databricks credentials required."""

import os
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def get_spark(app_name: str = "spindle", extra_conf: dict | None = None) -> SparkSession:
    cache = Path(os.environ.get("SPINDLE_IVY", "tmp/ivy")).resolve()
    cache.mkdir(parents=True, exist_ok=True)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPINDLE_MASTER", "local[4]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.memory", os.environ.get("SPINDLE_DRIVER_MEMORY", "4g"))
        .config(
            "spark.sql.shuffle.partitions",
            os.environ.get("SPINDLE_SHUFFLE_PARTITIONS", "8"),
        )
        .config("spark.ui.enabled", "false")
        .config("spark.databricks.delta.snapshotPartitions", "4")
        .config("spark.local.dir", str((cache.parent / "spark").resolve()))
        .config("spark.jars.ivy", str(cache))
        .config("spark.jars.repositories", "https://repo.maven.apache.org/maven2")
    )
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    jars = os.environ.get("SPINDLE_DELTA_JARS")
    builder = (
        builder.config("spark.jars", jars)
        if jars
        else configure_spark_with_delta_pip(builder)
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
