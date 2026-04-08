"""
REST API data loader — fetches JSON from APIs and converts to DataFrame.
"""
import json

import requests
from pyspark.sql import DataFrame, SparkSession

from .base_loader import BaseLoader


class ApiLoader(BaseLoader):
    """Loads data from REST API endpoints into Spark DataFrames."""

    def __init__(self, spark: SparkSession, config: dict):
        super().__init__(spark, config)

    def load(self, path: str, **kwargs) -> DataFrame:
        """
        Load data from a REST API.

        Args:
            path: The API URL endpoint.
            **kwargs: Optional keys —
                headers (dict), params (dict), json_path (str) for nested data.
        """
        headers = kwargs.get("headers", {"Accept": "application/json"})
        params = kwargs.get("params", {})
        json_path = kwargs.get("json_path", None)

        response = requests.get(path, headers=headers, params=params, timeout=30)
        response.raise_for_status()

        data = response.json()

        # Navigate nested JSON if json_path is provided (e.g., "results.data")
        if json_path:
            for key in json_path.split("."):
                data = data[key]

        if not isinstance(data, list):
            data = [data]

        # Convert to Spark DataFrame via JSON string
        json_strings = [json.dumps(record) for record in data]
        rdd = self.spark.sparkContext.parallelize(json_strings)
        df = self.spark.read.json(rdd)
        return self.add_metadata_columns(df, path)

    def supported_extensions(self) -> list[str]:
        return []  # API loader is triggered by URL, not file extension
