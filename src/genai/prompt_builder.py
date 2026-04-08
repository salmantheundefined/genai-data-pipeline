"""
Prompt builder — converts quality metrics into structured LLM prompts.
"""
import json

from src.quality.metrics import TableQualityReport


class PromptBuilder:
    """Builds LLM prompts from quality report data."""

    SYSTEM_PROMPT = """You are a senior data engineer reviewing automated data quality reports.
Your job is to analyze the metrics provided and generate a clear, actionable data quality report.

Guidelines:
- Use markdown formatting with headers and bullet points
- Categorize issues by severity: 🔴 Critical, 🟡 Warning, 🟢 Healthy
- For each issue, explain the business impact and suggest a fix
- Include a brief executive summary at the top
- End with recommended next steps
- Be specific — reference actual column names, percentages, and thresholds
- If the data quality is good, say so confidently
- Keep the tone professional but accessible"""

    def build_prompt(self, report: TableQualityReport) -> str:
        """Build the user prompt with serialized quality metrics."""
        metrics_json = json.dumps(report.to_dict(), indent=2, default=str)

        prompt = f"""Analyze the following data quality metrics and generate a comprehensive quality report.

## Pipeline Context
- **Table**: {report.table_name}
- **Generated at**: {report.generated_at}
- **Overall quality score**: {report.quality_score}/100

## Row Counts Across Layers
- Bronze (raw): {report.bronze_row_count:,}
- Silver (cleaned): {report.silver_row_count:,}
- Gold (aggregated): {report.gold_row_count:,}

## Quality Checks Summary
- Critical issues: {len(report.critical_checks)}
- Warnings: {len(report.warning_checks)}
- Healthy checks: {len(report.healthy_checks)}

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

        return prompt

    def build_messages(self, report: TableQualityReport) -> list[dict]:
        """Build the full messages array for the LLM API call."""
        return [
            {"role": "user", "content": self.build_prompt(report)},
        ]

    def get_system_prompt(self) -> str:
        return self.SYSTEM_PROMPT
