"""
Silver layer — cleaned, validated, deduplicated data.
"""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from src.utils.logger import get_logger

logger = get_logger(__name__)


class SilverLayer:
    """Cleans and validates Bronze data for the Silver layer."""

    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark
        self.silver_path = config["paths"]["silver"]
        Path(self.silver_path).mkdir(parents=True, exist_ok=True)

    def transform_in_memory(self, df: DataFrame, table_name: str, dedup_columns: list[str] = None) -> DataFrame:
        """
        Apply Silver transformations in memory (no file writes).
        1. Drop internal metadata columns from Bronze
        2. Trim whitespace from string columns
        3. Deduplicate rows
        4. Drop fully null rows
        5. Standardize column names
        """
        silver_df = df

        # 1. Drop Bronze metadata columns
        bronze_meta = ["_bronze_loaded_at", "_bronze_table", "_record_id"]
        for col_name in bronze_meta:
            if col_name in silver_df.columns:
                silver_df = silver_df.drop(col_name)

        # 2. Standardize column names
        for col_name in silver_df.columns:
            clean_name = (
                col_name.strip()
                .lower()
                .replace(" ", "_")
                .replace("-", "_")
                .replace(".", "_")
            )
            if clean_name != col_name:
                silver_df = silver_df.withColumnRenamed(col_name, clean_name)

        # 3. Trim whitespace from string columns
        string_cols = [
            f.name for f in silver_df.schema.fields
            if isinstance(f.dataType, StringType)
        ]
        for col_name in string_cols:
            silver_df = silver_df.withColumn(col_name, F.trim(F.col(col_name)))
            # Convert empty strings to null for proper null analysis
            silver_df = silver_df.withColumn(
                col_name,
                F.when(F.col(col_name) == "", None).otherwise(F.col(col_name))
            )

        # 4. Deduplicate
        before_dedup = silver_df.count()
        if dedup_columns:
            silver_df = silver_df.dropDuplicates(dedup_columns)
        else:
            data_cols = [c for c in silver_df.columns if not c.startswith("_")]
            silver_df = silver_df.dropDuplicates(data_cols)
        after_dedup = silver_df.count()

        # 5. Drop fully null rows
        silver_df = silver_df.dropna(how="all")

        # 6. Add Silver metadata
        silver_df = silver_df.withColumn("_silver_processed_at", F.current_timestamp())

        logger.info(
            f"Silver | {table_name} | {after_dedup} rows "
            f"(removed {before_dedup - after_dedup} duplicates)"
        )

        return silver_df

    # Keep old method for backward compatibility
    def transform(self, df: DataFrame, table_name: str, dedup_columns: list[str] = None) -> DataFrame:
        return self.transform_in_memory(df, table_name, dedup_columns)

    def read(self, table_name: str) -> DataFrame:
        return self.spark.read.json(f"{self.silver_path}/{table_name}/data.json")

    def list_tables(self) -> list[str]:
        return [p.name for p in Path(self.silver_path).iterdir() if p.is_dir()]
