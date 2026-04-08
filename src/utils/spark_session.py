"""
Spark session factory — creates and manages the SparkSession lifecycle.
"""
import os
import sys
import platform

from pyspark.sql import SparkSession


def get_spark_session(config: dict) -> SparkSession:
    """Create or retrieve a SparkSession from config."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    if platform.system() == "Windows":
        hadoop_home = os.environ.get("HADOOP_HOME", r"C:\hadoop")
        os.environ["HADOOP_HOME"] = hadoop_home

    spark_config = config.get("spark", {})

    custom_config = {}
    for key, value in spark_config.get("config", {}).items():
        if "delta" in str(value).lower():
            continue
        custom_config[key] = value

    builder = (
        SparkSession.builder
        .appName(spark_config.get("app_name", "GenAI-Data-Pipeline"))
        .master(spark_config.get("master", "local[*]"))
    )

    for key, value in custom_config.items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def stop_spark(spark: SparkSession) -> None:
    if spark:
        spark.stop()
