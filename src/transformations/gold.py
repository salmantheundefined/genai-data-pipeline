"""
Gold layer — business-level aggregations and metrics.
"""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType

from src.utils.logger import get_logger

logger = get_logger(__name__)


class GoldLayer:
    """Creates business-ready aggregations from Silver data."""

    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark
        self.gold_path = config["paths"]["gold"]
        Path(self.gold_path).mkdir(parents=True, exist_ok=True)

    def create_summary_in_memory(self, df: DataFrame, table_name: str) -> DataFrame:
        """Auto-generate a summary Gold table with basic stats for all numeric columns."""
        numeric_cols = [
            f.name for f in df.schema.fields
            if isinstance(f.dataType, NumericType) and not f.name.startswith("_")
        ]

        if not numeric_cols:
            logger.warning(f"Gold | {table_name} | No numeric columns for summary")
            return df

        agg_funcs = []
        for col_name in numeric_cols:
            agg_funcs.extend([
                F.count(F.col(col_name)).alias(f"{col_name}_count"),
                F.sum(F.col(col_name)).alias(f"{col_name}_sum"),
                F.avg(F.col(col_name)).alias(f"{col_name}_avg"),
                F.min(F.col(col_name)).alias(f"{col_name}_min"),
                F.max(F.col(col_name)).alias(f"{col_name}_max"),
                F.stddev(F.col(col_name)).alias(f"{col_name}_stddev"),
            ])

        gold_df = df.agg(*agg_funcs).withColumn("_gold_created_at", F.current_timestamp())

        logger.info(f"Gold | {table_name}_summary | auto-summary created")
        return gold_df

    def aggregate_in_memory(
        self,
        df: DataFrame,
        table_name: str,
        group_by: list[str],
        agg_expressions: dict[str, list[str]],
    ) -> DataFrame:
        """Create Gold aggregation from Silver DataFrame."""
        agg_funcs = []
        for col_name, funcs in agg_expressions.items():
            for func_name in funcs:
                agg_func = getattr(F, func_name)(F.col(col_name))
                agg_funcs.append(agg_func.alias(f"{col_name}_{func_name}"))

        gold_df = (
            df
            .groupBy(*group_by)
            .agg(*agg_funcs)
            .withColumn("_gold_created_at", F.current_timestamp())
            .orderBy(*group_by)
        )

        logger.info(f"Gold | {table_name} | {gold_df.count()} aggregated rows")
        return gold_df

    # Backward compatibility
    def create_summary(self, df, table_name):
        return self.create_summary_in_memory(df, table_name)

    def aggregate(self, df, table_name, group_by, agg_expressions):
        return self.aggregate_in_memory(df, table_name, group_by, agg_expressions)

    def read(self, table_name: str) -> DataFrame:
        return self.spark.read.json(f"{self.gold_path}/{table_name}/data.json")

    def list_tables(self) -> list[str]:
        return [p.name for p in Path(self.gold_path).iterdir() if p.is_dir()]
