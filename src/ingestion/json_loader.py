"""
JSON data loader — supports single-line and multi-line JSON.
"""
from pyspark.sql import DataFrame, SparkSession

from .base_loader import BaseLoader


class JsonLoader(BaseLoader):
    """Loads JSON files into Spark DataFrames."""

    def __init__(self, spark: SparkSession, config: dict):
        super().__init__(spark, config)
        self.json_options = config.get("ingestion", {}).get("json_options", {})

    def load(self, path: str, **kwargs) -> DataFrame:
        options = {**self.json_options, **kwargs}
        df = self.spark.read.options(**options).json(path)
        return self.add_metadata_columns(df, path)

    def supported_extensions(self) -> list[str]:
        return [".json", ".jsonl"]
