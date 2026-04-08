"""
Ingestion module — auto-routes files to the correct loader based on extension.
"""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from .base_loader import BaseLoader
from .csv_loader import CsvLoader
from .json_loader import JsonLoader
from .parquet_loader import ParquetLoader
from .api_loader import ApiLoader
from .data_fetcher import fetch_datasets, load_data_sources_config


class IngestionEngine:
    """Routes data sources to the appropriate loader."""

    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark
        self.config = config
        self._loaders: list[BaseLoader] = [
            CsvLoader(spark, config),
            JsonLoader(spark, config),
            ParquetLoader(spark, config),
        ]
        self._api_loader = ApiLoader(spark, config)

        self._ext_map: dict[str, BaseLoader] = {}
        for loader in self._loaders:
            for ext in loader.supported_extensions():
                self._ext_map[ext] = loader

    def ingest(self, source: str, **kwargs) -> DataFrame:
        """
        Ingest data from a file path or URL.
        Automatically detects format from file extension,
        or uses the API loader for URLs.
        """
        if source.startswith(("http://", "https://")):
            return self._api_loader.load(source, **kwargs)

        ext = Path(source).suffix.lower()
        loader = self._ext_map.get(ext)
        if not loader:
            raise ValueError(
                f"Unsupported file format: '{ext}'. "
                f"Supported: {list(self._ext_map.keys())}"
            )
        return loader.load(source, **kwargs)

    def ingest_directory(self, directory: str, **kwargs) -> dict[str, DataFrame]:
        """Ingest all supported files from a directory."""
        dir_path = Path(directory)
        results = {}
        for file_path in sorted(dir_path.iterdir()):
            if file_path.suffix.lower() in self._ext_map:
                results[file_path.name] = self.ingest(str(file_path), **kwargs)
        return results


__all__ = [
    "IngestionEngine",
    "BaseLoader",
    "CsvLoader",
    "JsonLoader",
    "ParquetLoader",
    "ApiLoader",
    "fetch_datasets",
    "load_data_sources_config",
]
