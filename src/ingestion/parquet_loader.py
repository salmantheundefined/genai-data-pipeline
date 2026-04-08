"""
Parquet data loader.
"""
from pyspark.sql import DataFrame, SparkSession

from .base_loader import BaseLoader


class ParquetLoader(BaseLoader):
    """Loads Parquet files into Spark DataFrames."""

    def __init__(self, spark: SparkSession, config: dict):
        super().__init__(spark, config)

    def load(self, path: str, **kwargs) -> DataFrame:
        df = self.spark.read.parquet(path)
        return self.add_metadata_columns(df, path)

    def supported_extensions(self) -> list[str]:
        return [".parquet", ".pq"]
