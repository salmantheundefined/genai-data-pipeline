"""
Tests for the transformation layers.
"""
import pytest
from pyspark.sql import SparkSession

from src.transformations import BronzeLayer, SilverLayer, GoldLayer


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("test-transformations")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def config(tmp_path):
    return {
        "paths": {
            "bronze": str(tmp_path / "bronze"),
            "silver": str(tmp_path / "silver"),
            "gold": str(tmp_path / "gold"),
        }
    }


@pytest.fixture
def sample_df(spark):
    data = [
        (1, "Alice", "alice@test.com", 100.0),
        (2, "Bob", "bob@test.com", 200.0),
        (3, "Charlie", None, 300.0),
        (2, "Bob", "bob@test.com", 200.0),  # Duplicate
        (4, None, None, None),  # Null row
    ]
    return spark.createDataFrame(data, ["id", "name", "email", "amount"])


class TestBronzeLayer:
    def test_write_and_read(self, spark, config, sample_df):
        bronze = BronzeLayer(spark, config)
        result = bronze.write(sample_df, "test_table")

        assert "_bronze_loaded_at" in result.columns
        assert "_bronze_table" in result.columns
        assert result.count() == 5

        # Read back
        read_df = bronze.read("test_table")
        assert read_df.count() == 5

    def test_list_tables(self, spark, config, sample_df):
        bronze = BronzeLayer(spark, config)
        bronze.write(sample_df, "table_a")
        bronze.write(sample_df, "table_b")

        tables = bronze.list_tables()
        assert "table_a" in tables
        assert "table_b" in tables


class TestSilverLayer:
    def test_deduplication(self, spark, config, sample_df):
        silver = SilverLayer(spark, config)
        result = silver.transform(sample_df, "test_dedup")

        # Original has 5 rows with 1 full duplicate and 1 all-null row
        assert result.count() < 5

    def test_column_name_standardization(self, spark, config):
        data = [(1, "test")]
        df = spark.createDataFrame(data, ["Order ID", "Customer-Name"])

        silver = SilverLayer(spark, config)
        result = silver.transform(df, "test_names")

        assert "order_id" in result.columns
        assert "customer_name" in result.columns

    def test_metadata_columns(self, spark, config, sample_df):
        silver = SilverLayer(spark, config)
        result = silver.transform(sample_df, "test_meta")

        assert "_silver_processed_at" in result.columns


class TestGoldLayer:
    def test_aggregate(self, spark, config):
        data = [
            ("North", "Laptop", 100.0),
            ("North", "Mouse", 30.0),
            ("South", "Laptop", 100.0),
        ]
        df = spark.createDataFrame(data, ["region", "product", "amount"])

        gold = GoldLayer(spark, config)
        result = gold.aggregate(
            df,
            "test_agg",
            group_by=["region"],
            agg_expressions={"amount": ["sum", "avg", "count"]},
        )

        assert result.count() == 2
        assert "amount_sum" in result.columns
        assert "amount_avg" in result.columns

    def test_create_summary(self, spark, config):
        data = [(1, 100.0), (2, 200.0), (3, 300.0)]
        df = spark.createDataFrame(data, ["id", "amount"])

        gold = GoldLayer(spark, config)
        result = gold.create_summary(df, "test_summary")

        assert "amount_avg" in result.columns
        assert "amount_min" in result.columns
        assert result.count() == 1
