"""
Quality metrics — data classes for structured quality results.
"""
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import Enum


class Severity(str, Enum):
    CRITICAL = "critical"
    WARNING = "warning"
    HEALTHY = "healthy"


@dataclass
class ColumnMetrics:
    """Quality metrics for a single column."""
    column_name: str
    data_type: str
    total_count: int
    null_count: int
    null_percentage: float
    distinct_count: int
    distinct_percentage: float
    # Numeric-only fields
    min_value: float = None
    max_value: float = None
    mean_value: float = None
    stddev_value: float = None
    outlier_count: int = 0
    # String-only fields
    min_length: int = None
    max_length: int = None
    avg_length: float = None
    empty_string_count: int = 0


@dataclass
class QualityCheck:
    """A single quality check result."""
    check_name: str
    severity: Severity
    message: str
    column: str = None
    actual_value: float = None
    threshold_value: float = None


@dataclass
class TableQualityReport:
    """Full quality report for a table across all layers."""
    table_name: str
    generated_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    # Row counts per layer
    bronze_row_count: int = 0
    silver_row_count: int = 0
    gold_row_count: int = 0
    # Column-level metrics (Silver layer)
    column_metrics: list[ColumnMetrics] = field(default_factory=list)
    # Quality checks
    checks: list[QualityCheck] = field(default_factory=list)
    # Schema info
    schema_columns: list[str] = field(default_factory=list)
    schema_drift_detected: bool = False
    new_columns: list[str] = field(default_factory=list)
    dropped_columns: list[str] = field(default_factory=list)
    # Overall score
    quality_score: float = 100.0
    duplicate_count: int = 0
    duplicate_percentage: float = 0.0

    def to_dict(self) -> dict:
        """Serialize the full report to a dict for JSON/LLM consumption."""
        return asdict(self)

    @property
    def critical_checks(self) -> list[QualityCheck]:
        return [c for c in self.checks if c.severity == Severity.CRITICAL]

    @property
    def warning_checks(self) -> list[QualityCheck]:
        return [c for c in self.checks if c.severity == Severity.WARNING]

    @property
    def healthy_checks(self) -> list[QualityCheck]:
        return [c for c in self.checks if c.severity == Severity.HEALTHY]
