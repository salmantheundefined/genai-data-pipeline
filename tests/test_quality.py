"""
Tests for the data quality profiler.
"""
import pytest
from pyspark.sql import SparkSession

from src.quality import DataProfiler, Severity


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("test-quality")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def config():
    return {
        "quality": {
            "thresholds": {
                "null_percentage_critical": 20.0,
                "null_percentage_warning": 5.0,
                "duplicate_percentage_critical": 10.0,
                "duplicate_percentage_warning": 1.0,
                "outlier_std_dev": 3.0,
            }
        }
    }


@pytest.fixture
def sample_df(spark):
    data = [
        (1, "Alice", 100.0),
        (2, "Bob", 200.0),
        (3, None, 300.0),
        (4, "Diana", 50000.0),  # Outlier
        (5, "Eve", 150.0),
    ]
    return spark.createDataFrame(data, ["id", "name", "amount"])


class TestDataProfiler:
    def test_profile_column_numeric(self, spark, config, sample_df):
        profiler = DataProfiler(spark, config)
        metrics = profiler.profile_column(sample_df, "amount")

        assert metrics.column_name == "amount"
        assert metrics.total_count == 5
        assert metrics.null_count == 0
        assert metrics.min_value == 100.0
        assert metrics.max_value == 50000.0
        assert metrics.mean_value is not None

    def test_profile_column_string_nulls(self, spark, config, sample_df):
        profiler = DataProfiler(spark, config)
        metrics = profiler.profile_column(sample_df, "name")

        assert metrics.null_count == 1
        assert metrics.null_percentage == 20.0

    def test_profile_table(self, spark, config, sample_df):
        profiler = DataProfiler(spark, config)
        report = profiler.profile_table(
            table_name="test_table",
            bronze_df=sample_df,
            silver_df=sample_df,
        )

        assert report.table_name == "test_table"
        assert report.bronze_row_count == 5
        assert report.silver_row_count == 5
        assert len(report.column_metrics) > 0
        assert len(report.checks) > 0

    def test_null_critical_detection(self, spark, config):
        # 50% nulls — should trigger critical
        data = [(1, "A"), (2, None), (3, None), (4, "D")]
        df = spark.createDataFrame(data, ["id", "name"])

        profiler = DataProfiler(spark, config)
        report = profiler.profile_table("null_test", silver_df=df)

        critical_checks = [
            c for c in report.checks
            if c.severity == Severity.CRITICAL and c.column == "name"
        ]
        assert len(critical_checks) > 0

    def test_quality_score(self, spark, config, sample_df):
        profiler = DataProfiler(spark, config)
        report = profiler.profile_table("score_test", silver_df=sample_df)

        assert 0 <= report.quality_score <= 100

    def test_report_serialization(self, spark, config, sample_df):
        profiler = DataProfiler(spark, config)
        report = profiler.profile_table("serial_test", silver_df=sample_df)

        report_dict = report.to_dict()
        assert "table_name" in report_dict
        assert "column_metrics" in report_dict
        assert "checks" in report_dict
