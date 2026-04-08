"""
Abstract base loader — all format-specific loaders inherit from this.
"""
from abc import ABC, abstractmethod

from pyspark.sql import DataFrame, SparkSession


class BaseLoader(ABC):
    """Base class for all data loaders."""

    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark
        self.config = config

    @abstractmethod
    def load(self, path: str, **kwargs) -> DataFrame:
        """Load data from the given path and return a Spark DataFrame."""
        pass

    @abstractmethod
    def supported_extensions(self) -> list[str]:
        """Return list of file extensions this loader supports."""
        pass

    def add_metadata_columns(self, df: DataFrame, source_path: str) -> DataFrame:
        """Add ingestion metadata columns to the DataFrame."""
        from pyspark.sql import functions as F

        return (
            df
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.lit(source_path))
            .withColumn("_record_id", F.monotonically_increasing_id())
        )
