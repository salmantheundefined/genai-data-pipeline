# 🔥 GenAI Data Quality Pipeline

An end-to-end data engineering pipeline built with **PySpark** that ingests data from multiple sources, processes it through a **Medallion Architecture** (Bronze → Silver → Gold), runs automated data quality profiling, and uses **GenAI (LLM)** to generate human-readable data quality reports.

## Architecture

```
Data Sources (CSV, JSON, Parquet, APIs)
        │
        ▼
┌─────────────────────────┐
│  PySpark Ingestion      │  ← Schema detection, format routing
└─────────┬───────────────┘
          ▼
┌────────┐  ┌────────┐  ┌────────┐
│ Bronze │→ │ Silver │→ │  Gold  │  ← Medallion in local Parquet/Delta
└────────┘  └────────┘  └────────┘
          ▼
┌─────────────────────────┐
│  PySpark Quality Engine │  ← Nulls, duplicates, outliers, drift
└─────────┬───────────────┘
          ▼
┌─────────────────────────┐
│  GenAI Report Generator │  ← LLM turns metrics into insights
└─────────┬───────────────┘
          ▼
   Reports (MD/HTML) + Audit Log + Dashboard
```

## Features

- **Multi-format ingestion**: CSV, JSON, Parquet, API responses
- **Medallion Architecture**: Bronze (raw) → Silver (cleaned) → Gold (aggregated)
- **Automated data quality profiling**: Null analysis, duplicate detection, outlier detection, schema drift tracking
- **GenAI-powered reports**: LLM generates natural language quality reports with severity scoring
- **Audit logging**: Full pipeline run history in SQLite
- **CI/CD ready**: GitHub Actions workflow included
- **Fully portable**: Clone, install, run — no cloud dependencies

## Quick Start

### Prerequisites
- Python 3.9+
- Java 11+ (required for PySpark)

### Installation

```bash
git clone https://github.com/YOUR_USERNAME/genai-data-pipeline.git
cd genai-data-pipeline
pip install -r requirements.txt
```

### Configuration

```bash
cp configs/config.example.yaml configs/config.yaml
# Add your LLM API key to .env
echo "LLM_API_KEY=your-api-key-here" > .env
```

### Run the Pipeline

```bash
# Full pipeline run
python main.py --config configs/config.yaml

# Run specific layers
python main.py --layer ingestion
python main.py --layer bronze
python main.py --layer silver
python main.py --layer gold
python main.py --layer quality
python main.py --layer report

# Run with sample data
python main.py --sample
```

### Run Tests

```bash
pytest tests/ -v
```

## Project Structure

```
genai-data-pipeline/
├── src/
│   ├── ingestion/          # Multi-format data loaders
│   │   ├── __init__.py
│   │   ├── base_loader.py  # Abstract loader interface
│   │   ├── csv_loader.py
│   │   ├── json_loader.py
│   │   ├── parquet_loader.py
│   │   └── api_loader.py
│   ├── transformations/    # Medallion layer logic
│   │   ├── __init__.py
│   │   ├── bronze.py
│   │   ├── silver.py
│   │   └── gold.py
│   ├── quality/            # Data quality profiling
│   │   ├── __init__.py
│   │   ├── profiler.py
│   │   ├── validators.py
│   │   └── metrics.py
│   ├── genai/              # LLM report generation
│   │   ├── __init__.py
│   │   ├── prompt_builder.py
│   │   ├── llm_client.py
│   │   └── report_generator.py
│   └── utils/              # Shared utilities
│       ├── __init__.py
│       ├── spark_session.py
│       ├── config.py
│       ├── logger.py
│       └── audit.py
├── tests/
│   ├── test_ingestion.py
│   ├── test_transformations.py
│   ├── test_quality.py
│   └── test_genai.py
├── data/
│   ├── raw/                # Input data lands here
│   └── sample/             # Sample datasets for demo
├── reports/                # Generated quality reports
├── configs/
│   ├── config.yaml
│   └── config.example.yaml
├── .github/
│   └── workflows/
│       └── pipeline.yml
├── main.py                 # CLI entry point
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Processing | PySpark (local mode) |
| Storage | Parquet / Delta Lake |
| Quality | Custom PySpark profiler |
| GenAI | Claude API / OpenAI API |
| Audit | SQLite |
| CI/CD | GitHub Actions |
| Testing | pytest + pyspark.testing |
| Dashboard | Streamlit (optional) |

## Sample Output

After running the pipeline, you'll find AI-generated reports in `reports/` like:

```
## Data Quality Report — orders_2024
Generated: 2024-01-15 14:30:00

### 🔴 Critical Issues
- Column `customer_email` has 23.4% null values (threshold: 5%)
- 1,247 duplicate rows detected in Silver layer

### 🟡 Warnings
- Column `order_amount` has 34 outliers (>3σ from mean)
- Schema drift detected: new column `discount_code` in source

### 🟢 Healthy
- Row count consistency: Bronze(50,000) → Silver(48,753) → Gold(12,431) ✓
- All type casts successful
- Freshness: data is 2 hours old (SLA: 24h) ✓
```

## License

MIT
