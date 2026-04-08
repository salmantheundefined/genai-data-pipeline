"""
CSV data loader with configurable options.
"""
from pyspark.sql import DataFrame, SparkSession

from .base_loader import BaseLoader


class CsvLoader(BaseLoader):
    """Loads CSV files into Spark DataFrames."""

    def __init__(self, spark: SparkSession, config: dict):
        super().__init__(spark, config)
        self.csv_options = config.get("ingestion", {}).get("csv_options", {})

    def load(self, path: str, **kwargs) -> DataFrame:
        options = {**self.csv_options, **kwargs}
        df = self.spark.read.options(**options).csv(path)
        return self.add_metadata_columns(df, path)

    def supported_extensions(self) -> list[str]:
        return [".csv", ".tsv", ".txt"]
