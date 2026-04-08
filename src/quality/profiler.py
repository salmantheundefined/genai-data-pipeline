"""
PySpark data quality profiler — computes column-level and table-level metrics.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType, StringType

from src.utils.logger import get_logger
from .metrics import ColumnMetrics, TableQualityReport, QualityCheck, Severity

logger = get_logger(__name__)


class DataProfiler:
    """Profiles a Spark DataFrame and produces structured quality metrics."""

    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark
        self.thresholds = config.get("quality", {}).get("thresholds", {})

    def profile_column(self, df: DataFrame, col_name: str) -> ColumnMetrics:
        """Compute quality metrics for a single column."""
        field = df.schema[col_name]
        total = df.count()

        # Base metrics
        null_count = df.filter(F.col(col_name).isNull()).count()
        distinct_count = df.select(col_name).distinct().count()

        metrics = ColumnMetrics(
            column_name=col_name,
            data_type=str(field.dataType),
            total_count=total,
            null_count=null_count,
            null_percentage=round((null_count / total) * 100, 2) if total > 0 else 0,
            distinct_count=distinct_count,
            distinct_percentage=round((distinct_count / total) * 100, 2) if total > 0 else 0,
        )

        # Numeric columns — stats + outliers
        if isinstance(field.dataType, NumericType):
            stats = df.select(
                F.min(col_name).alias("min_val"),
                F.max(col_name).alias("max_val"),
                F.avg(col_name).alias("mean_val"),
                F.stddev(col_name).alias("stddev_val"),
            ).first()

            metrics.min_value = float(stats["min_val"]) if stats["min_val"] is not None else None
            metrics.max_value = float(stats["max_val"]) if stats["max_val"] is not None else None
            metrics.mean_value = round(float(stats["mean_val"]), 4) if stats["mean_val"] is not None else None
            metrics.stddev_value = round(float(stats["stddev_val"]), 4) if stats["stddev_val"] is not None else None

            # Outlier detection (> N standard deviations from mean)
            if metrics.mean_value is not None and metrics.stddev_value is not None and metrics.stddev_value > 0:
                std_threshold = self.thresholds.get("outlier_std_dev", 3.0)
                lower = metrics.mean_value - (std_threshold * metrics.stddev_value)
                upper = metrics.mean_value + (std_threshold * metrics.stddev_value)
                metrics.outlier_count = df.filter(
                    (F.col(col_name) < lower) | (F.col(col_name) > upper)
                ).count()

        # String columns — length stats
        if isinstance(field.dataType, StringType):
            str_stats = df.filter(F.col(col_name).isNotNull()).select(
                F.min(F.length(col_name)).alias("min_len"),
                F.max(F.length(col_name)).alias("max_len"),
                F.avg(F.length(col_name)).alias("avg_len"),
            ).first()

            metrics.min_length = int(str_stats["min_len"]) if str_stats["min_len"] is not None else None
            metrics.max_length = int(str_stats["max_len"]) if str_stats["max_len"] is not None else None
            metrics.avg_length = round(float(str_stats["avg_len"]), 2) if str_stats["avg_len"] is not None else None

            metrics.empty_string_count = df.filter(
                (F.col(col_name) == "") | (F.col(col_name).isNull())
            ).count()

        return metrics

    def profile_table(
        self,
        table_name: str,
        bronze_df: DataFrame = None,
        silver_df: DataFrame = None,
        gold_df: DataFrame = None,
    ) -> TableQualityReport:
        """
        Profile a table across all medallion layers.
        The primary profiling is done on the Silver layer.
        """
        report = TableQualityReport(table_name=table_name)

        # Row counts per layer
        if bronze_df is not None:
            report.bronze_row_count = bronze_df.count()
        if silver_df is not None:
            report.silver_row_count = silver_df.count()
        if gold_df is not None:
            report.gold_row_count = gold_df.count()

        # Primary profiling on Silver (or Bronze if Silver not available)
        primary_df = silver_df if silver_df is not None else bronze_df
        if primary_df is None:
            logger.warning(f"No DataFrame provided for profiling {table_name}")
            return report

        # Schema info
        data_cols = [c for c in primary_df.columns if not c.startswith("_")]
        report.schema_columns = data_cols

        # Column-level profiling
        logger.info(f"Profiling {len(data_cols)} columns for {table_name}...")
        for col_name in data_cols:
            col_metrics = self.profile_column(primary_df, col_name)
            report.column_metrics.append(col_metrics)

        # Duplicate detection on Silver
        if silver_df is not None:
            total = silver_df.count()
            distinct = silver_df.select(data_cols).distinct().count()
            report.duplicate_count = total - distinct
            report.duplicate_percentage = (
                round((report.duplicate_count / total) * 100, 2) if total > 0 else 0
            )

        # Run quality checks
        report.checks = self._run_checks(report)

        # Compute overall quality score
        report.quality_score = self._compute_score(report)

        logger.info(
            f"Quality | {table_name} | score={report.quality_score:.1f} | "
            f"critical={len(report.critical_checks)} | warnings={len(report.warning_checks)}"
        )

        return report

    def _run_checks(self, report: TableQualityReport) -> list[QualityCheck]:
        """Run all quality checks and return results."""
        checks = []

        null_critical = self.thresholds.get("null_percentage_critical", 20.0)
        null_warning = self.thresholds.get("null_percentage_warning", 5.0)
        dup_critical = self.thresholds.get("duplicate_percentage_critical", 10.0)
        dup_warning = self.thresholds.get("duplicate_percentage_warning", 1.0)

        # Null checks per column
        for cm in report.column_metrics:
            if cm.null_percentage >= null_critical:
                checks.append(QualityCheck(
                    check_name="null_analysis",
                    severity=Severity.CRITICAL,
                    column=cm.column_name,
                    message=f"Column '{cm.column_name}' has {cm.null_percentage}% null values",
                    actual_value=cm.null_percentage,
                    threshold_value=null_critical,
                ))
            elif cm.null_percentage >= null_warning:
                checks.append(QualityCheck(
                    check_name="null_analysis",
                    severity=Severity.WARNING,
                    column=cm.column_name,
                    message=f"Column '{cm.column_name}' has {cm.null_percentage}% null values",
                    actual_value=cm.null_percentage,
                    threshold_value=null_warning,
                ))
            else:
                checks.append(QualityCheck(
                    check_name="null_analysis",
                    severity=Severity.HEALTHY,
                    column=cm.column_name,
                    message=f"Column '{cm.column_name}' null rate is healthy ({cm.null_percentage}%)",
                    actual_value=cm.null_percentage,
                ))

        # Duplicate check
        if report.duplicate_percentage >= dup_critical:
            checks.append(QualityCheck(
                check_name="duplicate_detection",
                severity=Severity.CRITICAL,
                message=f"{report.duplicate_count} duplicates ({report.duplicate_percentage}%)",
                actual_value=report.duplicate_percentage,
                threshold_value=dup_critical,
            ))
        elif report.duplicate_percentage >= dup_warning:
            checks.append(QualityCheck(
                check_name="duplicate_detection",
                severity=Severity.WARNING,
                message=f"{report.duplicate_count} duplicates ({report.duplicate_percentage}%)",
                actual_value=report.duplicate_percentage,
                threshold_value=dup_warning,
            ))
        else:
            checks.append(QualityCheck(
                check_name="duplicate_detection",
                severity=Severity.HEALTHY,
                message=f"Duplicate rate is healthy ({report.duplicate_percentage}%)",
                actual_value=report.duplicate_percentage,
            ))

        # Outlier checks
        for cm in report.column_metrics:
            if cm.outlier_count and cm.outlier_count > 0:
                pct = round((cm.outlier_count / cm.total_count) * 100, 2)
                severity = Severity.WARNING if pct < 5 else Severity.CRITICAL
                checks.append(QualityCheck(
                    check_name="outlier_detection",
                    severity=severity,
                    column=cm.column_name,
                    message=f"Column '{cm.column_name}' has {cm.outlier_count} outliers ({pct}%)",
                    actual_value=pct,
                ))

        # Row count consistency
        if report.bronze_row_count > 0 and report.silver_row_count > 0:
            drop_pct = round(
                ((report.bronze_row_count - report.silver_row_count) / report.bronze_row_count) * 100, 2
            )
            if drop_pct > 20:
                checks.append(QualityCheck(
                    check_name="row_count_consistency",
                    severity=Severity.CRITICAL,
                    message=f"Large row drop Bronze→Silver: {drop_pct}% ({report.bronze_row_count}→{report.silver_row_count})",
                    actual_value=drop_pct,
                ))
            else:
                checks.append(QualityCheck(
                    check_name="row_count_consistency",
                    severity=Severity.HEALTHY,
                    message=f"Row counts consistent: Bronze({report.bronze_row_count})→Silver({report.silver_row_count})→Gold({report.gold_row_count})",
                ))

        return checks

    def _compute_score(self, report: TableQualityReport) -> float:
        """Compute an overall quality score (0-100)."""
        score = 100.0
        for check in report.checks:
            if check.severity == Severity.CRITICAL:
                score -= 15
            elif check.severity == Severity.WARNING:
                score -= 5
        return max(0.0, round(score, 1))
