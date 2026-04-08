"""
Tests for the GenAI report generation module.
"""
import pytest

from src.quality.metrics import TableQualityReport, ColumnMetrics, QualityCheck, Severity
from src.genai.prompt_builder import PromptBuilder
from src.genai.llm_client import LLMClient


@pytest.fixture
def sample_report():
    report = TableQualityReport(
        table_name="test_orders",
        bronze_row_count=1000,
        silver_row_count=980,
        gold_row_count=50,
        quality_score=75.0,
        duplicate_count=20,
        duplicate_percentage=2.0,
    )
    report.column_metrics = [
        ColumnMetrics(
            column_name="email",
            data_type="StringType",
            total_count=1000,
            null_count=150,
            null_percentage=15.0,
            distinct_count=830,
            distinct_percentage=83.0,
        ),
        ColumnMetrics(
            column_name="amount",
            data_type="DoubleType",
            total_count=1000,
            null_count=0,
            null_percentage=0.0,
            distinct_count=450,
            distinct_percentage=45.0,
            min_value=1.99,
            max_value=15000.0,
            mean_value=245.50,
            stddev_value=890.20,
            outlier_count=12,
        ),
    ]
    report.checks = [
        QualityCheck(
            check_name="null_analysis",
            severity=Severity.WARNING,
            column="email",
            message="Column 'email' has 15.0% null values",
            actual_value=15.0,
            threshold_value=5.0,
        ),
        QualityCheck(
            check_name="outlier_detection",
            severity=Severity.WARNING,
            column="amount",
            message="Column 'amount' has 12 outliers",
            actual_value=1.2,
        ),
    ]
    return report


class TestPromptBuilder:
    def test_build_prompt(self, sample_report):
        builder = PromptBuilder()
        prompt = builder.build_prompt(sample_report)

        assert "test_orders" in prompt
        assert "75.0/100" in prompt
        assert "1,000" in prompt  # Bronze rows
        assert "980" in prompt  # Silver rows

    def test_build_messages(self, sample_report):
        builder = PromptBuilder()
        messages = builder.build_messages(sample_report)

        assert len(messages) == 1
        assert messages[0]["role"] == "user"

    def test_system_prompt(self):
        builder = PromptBuilder()
        system = builder.get_system_prompt()

        assert "data engineer" in system.lower()
        assert "markdown" in system.lower()


class TestLLMClient:
    def test_mock_response_without_key(self):
        config = {"genai": {"provider": "anthropic", "api_key": ""}}
        client = LLMClient(config)
        response = client.generate("system", [{"role": "user", "content": "test"}])

        assert "Mock" in response or "mock" in response.lower()

    def test_unsupported_provider(self):
        config = {"genai": {"provider": "unsupported", "api_key": "fake-key"}}
        client = LLMClient(config)

        with pytest.raises(ValueError, match="Unsupported LLM provider"):
            client.generate("system", [{"role": "user", "content": "test"}])
