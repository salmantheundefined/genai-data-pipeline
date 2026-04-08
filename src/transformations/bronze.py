"""
Bronze layer — raw data landing zone.
Stores data as-is with metadata columns.
"""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.utils.logger import get_logger

logger = get_logger(__name__)


class BronzeLayer:
    """Writes raw ingested data to Bronze layer."""

    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark
        self.bronze_path = config["paths"]["bronze"]
        Path(self.bronze_path).mkdir(parents=True, exist_ok=True)

    def add_metadata(self, df: DataFrame, table_name: str) -> DataFrame:
        """Add Bronze metadata columns (in memory, no file write)."""
        bronze_df = (
            df
            .withColumn("_bronze_loaded_at", F.current_timestamp())
            .withColumn("_bronze_table", F.lit(table_name))
        )
        row_count = bronze_df.count()
        logger.info(f"Bronze | {table_name} | {row_count} rows")
        return bronze_df

    # Backward compat
    def write(self, df: DataFrame, table_name: str) -> DataFrame:
        return self.add_metadata(df, table_name)

    def read(self, table_name: str) -> DataFrame:
        return self.spark.read.json(f"{self.bronze_path}/{table_name}/data.json")

    def list_tables(self) -> list[str]:
        return [p.name for p in Path(self.bronze_path).iterdir() if p.is_dir()]
