"""
Tests for the LangChain-based GenAI report generation module.
"""
import pytest

from src.quality.metrics import TableQualityReport, ColumnMetrics, QualityCheck, Severity
from src.genai.prompt_builder import build_prompt_template, get_prompt_variables, build_chain
from src.genai.llm_client import get_llm, get_mock_response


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
    def test_build_prompt_template(self):
        template = build_prompt_template()
        assert template is not None
        # Should have system and human messages
        assert len(template.messages) == 2

    def test_get_prompt_variables(self, sample_report):
        variables = get_prompt_variables(sample_report)

        assert variables["table_name"] == "test_orders"
        assert variables["quality_score"] == 75.0
        assert variables["critical_count"] == 0
        assert variables["warning_count"] == 2
        assert "1,000" in variables["bronze_rows"]
        assert "metrics_json" in variables

    def test_prompt_template_renders(self, sample_report):
        template = build_prompt_template()
        variables = get_prompt_variables(sample_report)
        messages = template.format_messages(**variables)

        # System message should mention data engineer
        assert "data engineer" in messages[0].content.lower()
        # Human message should contain the table name
        assert "test_orders" in messages[1].content


class TestLLMClient:
    def test_no_key_returns_none(self):
        config = {"genai": {"provider": "anthropic", "api_key": ""}}
        llm = get_llm(config)
        assert llm is None

    def test_mock_response(self):
        response = get_mock_response()
        assert "Mock" in response or "mock" in response.lower()
        assert "LLM_API_KEY" in response

    def test_unsupported_provider(self):
        config = {"genai": {"provider": "unsupported", "api_key": "fake-key"}}
        llm = get_llm(config)
        # Error is caught internally, returns None
        assert llm is None
