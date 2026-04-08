"""
Prompt builder — uses LangChain prompt templates for structured report generation.
"""
import json

from langchain_core.prompts import ChatPromptTemplate
from langchain_core.output_parsers import StrOutputParser

from src.quality.metrics import TableQualityReport


# System prompt as a constant
SYSTEM_PROMPT = """You are a senior data engineer reviewing automated data quality reports.
Your job is to analyze the metrics provided and generate a clear, actionable data quality report.

Guidelines:
- Use markdown formatting with headers and bullet points
- Categorize issues by severity: CRITICAL, WARNING, HEALTHY
- For each issue, explain the business impact and suggest a fix
- Include a brief executive summary at the top
- End with recommended next steps
- Be specific — reference actual column names, percentages, and thresholds
- If the data quality is good, say so confidently
- Keep the tone professional but accessible"""

# Human prompt template with variables
HUMAN_TEMPLATE = """Analyze the following data quality metrics and generate a comprehensive quality report.

## Pipeline Context
- **Table**: {table_name}
- **Generated at**: {generated_at}
- **Overall quality score**: {quality_score}/100

## Row Counts Across Layers
- Bronze (raw): {bronze_rows}
- Silver (cleaned): {silver_rows}
- Gold (aggregated): {gold_rows}

## Quality Checks Summary
- Critical issues: {critical_count}
- Warnings: {warning_count}
- Healthy checks: {healthy_count}

## Full Metrics (JSON)
```json
{metrics_json}
```

Generate a data quality report in markdown format with:
1. Executive summary (2-3 sentences)
2. Critical issues with business impact and recommended fixes
3. Warnings with context
4. Healthy indicators
5. Column-level highlights (focus on problematic columns)
6. Recommended next steps for the data engineering team"""


def build_prompt_template() -> ChatPromptTemplate:
    """Build a LangChain ChatPromptTemplate for report generation."""
    return ChatPromptTemplate.from_messages([
        ("system", SYSTEM_PROMPT),
        ("human", HUMAN_TEMPLATE),
    ])


def build_chain(llm):
    """Build a LangChain chain: prompt -> LLM -> string output."""
    prompt = build_prompt_template()
    output_parser = StrOutputParser()
    return prompt | llm | output_parser


def get_prompt_variables(report: TableQualityReport) -> dict:
    """Extract prompt variables from a quality report."""
    return {
        "table_name": report.table_name,
        "generated_at": report.generated_at,
        "quality_score": report.quality_score,
        "bronze_rows": f"{report.bronze_row_count:,}",
        "silver_rows": f"{report.silver_row_count:,}",
        "gold_rows": f"{report.gold_row_count:,}",
        "critical_count": len(report.critical_checks),
        "warning_count": len(report.warning_checks),
        "healthy_count": len(report.healthy_checks),
        "metrics_json": json.dumps(report.to_dict(), indent=2, default=str),
    }
