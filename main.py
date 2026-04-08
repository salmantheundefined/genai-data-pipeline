"""
GenAI Data Quality Pipeline — CLI entry point.

Fetches real Brazilian e-commerce data (Olist), processes through
Medallion architecture (Bronze > Silver > Gold), profiles quality,
and generates AI-powered quality reports.

Usage:
    python main.py                    # Full pipeline with real data
    python main.py --max-datasets 3   # Limit to 3 datasets (faster)
    python main.py --layer quality    # Run specific layer only
    python main.py --sample           # Use local sample data (offline mode)
"""
import csv
import json
import os
import sys
import uuid
import argparse
import shutil
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from src.utils import load_config, ensure_directories, get_spark_session, stop_spark, get_logger, AuditLogger
from src.ingestion import IngestionEngine
from src.ingestion.data_fetcher import fetch_datasets, load_data_sources_config
from src.transformations import BronzeLayer, SilverLayer, GoldLayer
from src.quality import DataProfiler
from src.genai import ReportGenerator


def generate_sample_data(sample_path: str):
    """Generate local sample datasets (offline fallback)."""
    Path(sample_path).mkdir(parents=True, exist_ok=True)

    orders_dir = os.path.join(sample_path, "orders")
    shutil.rmtree(orders_dir, ignore_errors=True)
    os.makedirs(orders_dir)

    headers = ["order_id", "customer_name", "customer_email", "product", "quantity", "price", "order_date", "region"]
    rows = [
        [1, "Alice Johnson", "alice@example.com", "Laptop", 1, 999.99, "2024-01-15", "North"],
        [2, "Bob Smith", "bob@example.com", "Mouse", 2, 29.99, "2024-01-15", "South"],
        [3, "Charlie Brown", "", "Keyboard", 1, 79.99, "2024-01-16", "North"],
        [4, "Diana Prince", "diana@example.com", "Monitor", 1, 449.99, "2024-01-16", "East"],
        [5, "Eve Davis", "eve@example.com", "Laptop", 1, 999.99, "2024-01-17", "West"],
        [6, "Frank Miller", "", "Mouse", 5, 29.99, "2024-01-17", "North"],
        [7, "Grace Lee", "grace@example.com", "Keyboard", 3, 79.99, "2024-01-18", "South"],
        [8, "Hank Wilson", "hank@example.com", "Webcam", 1, 59.99, "2024-01-18", "East"],
        [9, "Ivy Chen", "", "Laptop", 2, 999.99, "2024-01-19", "West"],
        [10, "Jack Brown", "jack@example.com", "Mouse", 1, 29.99, "2024-01-19", "North"],
        [10, "Jack Brown", "jack@example.com", "Mouse", 1, 29.99, "2024-01-19", "North"],
        [3, "Charlie Brown", "", "Keyboard", 1, 79.99, "2024-01-16", "North"],
        [11, "Karen White", "karen@example.com", "Server", 1, 15000.00, "2024-01-20", "East"],
        [12, "", "", "", "", "", "2024-01-20", ""],
        [13, "Leo Garcia", "leo@example.com", "Cable", 100, 2.99, "2024-01-20", "South"],
        [14, "Mia Taylor", "mia@example.com", "Laptop", 1, 1099.99, "2024-01-21", "North"],
        [15, "Noah Anderson", "", "Monitor", 2, 449.99, "2024-01-21", "West"],
        [16, "Olivia Martinez", "olivia@example.com", "Keyboard", 1, 79.99, "2024-01-22", "East"],
        [17, "Paul Thomas", "paul@example.com", "Mouse", 3, 29.99, "2024-01-22", "South"],
        [18, "Quinn Robinson", "", "Webcam", 2, 59.99, "2024-01-23", "North"],
    ]

    with open(os.path.join(orders_dir, "orders.csv"), "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)

    print("Sample data generated (offline mode).")
    return {"orders": os.path.join(orders_dir, "orders.csv")}


def save_df_via_python(df, output_path: str):
    """Save a Spark DataFrame using Python I/O (bypasses Hadoop NativeIO)."""
    Path(output_path).mkdir(parents=True, exist_ok=True)
    rows = df.toJSON().collect()
    with open(os.path.join(output_path, "data.json"), "w", encoding="utf-8") as f:
        for row in rows:
            f.write(row + "\n")


def run_pipeline(config: dict, use_sample: bool = False, layer: str = None, max_datasets: int = None):
    """Execute the full pipeline."""
    logger = get_logger("pipeline", config)
    ensure_directories(config)

    spark = get_spark_session(config)
    audit = AuditLogger(config["paths"]["audit_db"])
    run_id = str(uuid.uuid4())[:8]

    try:
        logger.info(f"Pipeline run {run_id} started")
        audit.start_run(run_id, layer or "full", "sample" if use_sample else "olist-ecommerce")

        # ── DATA SOURCES ──
        engine = IngestionEngine(spark, config)

        if use_sample:
            sources = generate_sample_data(config["paths"]["sample_data"])
        else:
            # Fetch real e-commerce data from the internet
            logger.info("Fetching real e-commerce data from Olist public dataset...")
            data_config = load_data_sources_config("configs/data_sources.yaml")
            datasets = data_config.get("datasets", None)

            raw_path = config["paths"]["raw_data"]
            sources = fetch_datasets(
                output_dir=raw_path,
                datasets=datasets,
                max_datasets=max_datasets,
            )

            if not sources:
                logger.error("Failed to download any datasets. Try --sample for offline mode.")
                return

        all_reports = []

        for source_name, source_path in sources.items():
            logger.info(f"{'='*50}")
            logger.info(f"Processing: {source_name}")
            logger.info(f"{'='*50}")

            # INGEST
            raw_df = engine.ingest(source_path)
            row_count = raw_df.count()
            logger.info(f"Ingested {row_count:,} rows from {source_name}")
            if layer == "ingestion":
                raw_df.show(5, truncate=False)
                continue

            # BRONZE
            bronze = BronzeLayer(spark, config)
            bronze_df = bronze.add_metadata(raw_df, source_name)
            save_df_via_python(bronze_df, os.path.join(config["paths"]["bronze"], source_name))
            if layer == "bronze":
                bronze_df.show(5, truncate=False)
                continue

            # SILVER
            silver = SilverLayer(spark, config)
            silver_df = silver.transform_in_memory(bronze_df, source_name)
            save_df_via_python(silver_df, os.path.join(config["paths"]["silver"], source_name))
            if layer == "silver":
                silver_df.show(5, truncate=False)
                continue

            # GOLD
            gold = GoldLayer(spark, config)
            gold_df = gold.create_summary_in_memory(silver_df, f"{source_name}_summary")
            save_df_via_python(gold_df, os.path.join(config["paths"]["gold"], source_name))
            if layer == "gold":
                gold_df.show(5, truncate=False)
                continue

            # QUALITY
            profiler = DataProfiler(spark, config)
            quality_report = profiler.profile_table(
                table_name=source_name,
                bronze_df=bronze_df,
                silver_df=silver_df,
                gold_df=gold_df,
            )
            all_reports.append(quality_report)

            if layer == "quality":
                print(f"\nQuality Score: {quality_report.quality_score}/100")
                print(f"Critical: {len(quality_report.critical_checks)}")
                print(f"Warnings: {len(quality_report.warning_checks)}")
                continue

            # GENAI REPORT
            if layer in [None, "full", "report"]:
                report_gen = ReportGenerator(config)
                report_path = report_gen.generate(quality_report)
                print(f"Report saved: {report_path}")

        # AUDIT
        total_score = (
            sum(r.quality_score for r in all_reports) / len(all_reports)
            if all_reports else 0
        )
        audit.finish_run(
            run_id,
            status="success",
            quality_score=total_score,
            metrics={"sources_processed": len(sources), "reports_generated": len(all_reports)},
        )
        logger.info(f"Pipeline run {run_id} completed | Avg quality: {total_score:.1f}/100")

    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        audit.finish_run(run_id, status="failed", error_message=str(e))
        raise

    finally:
        stop_spark(spark)


def main():
    parser = argparse.ArgumentParser(description="GenAI Data Quality Pipeline")
    parser.add_argument("--config", default="configs/config.yaml", help="Path to config file")
    parser.add_argument("--sample", action="store_true", help="Use local sample data (offline mode)")
    parser.add_argument("--layer", type=str, default=None, help="Run specific layer only")
    parser.add_argument("--max-datasets", type=int, default=None,
                        help="Limit number of datasets to process (e.g., 3 for faster runs)")
    args = parser.parse_args()

    config_path = Path(args.config)
    if not config_path.exists():
        example = Path("configs/config.example.yaml")
        if example.exists():
            shutil.copy(example, config_path)
            print(f"Created {config_path} from example config")

    config = load_config(args.config)
    run_pipeline(config, use_sample=args.sample, layer=args.layer, max_datasets=args.max_datasets)


if __name__ == "__main__":
    main()
