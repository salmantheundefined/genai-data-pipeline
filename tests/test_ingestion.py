"""
Tests for the ingestion module.
"""
import pytest
from pyspark.sql import SparkSession

from src.ingestion import IngestionEngine, CsvLoader, JsonLoader


@pytest.fixture(scope="session")
def spark():
    """Create a test SparkSession."""
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("test-pipeline")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def config():
    return {
        "ingestion": {
            "csv_options": {"header": True, "inferSchema": True},
            "json_options": {"multiLine": True},
        }
    }


@pytest.fixture
def sample_csv(tmp_path):
    """Create a sample CSV file."""
    csv_content = "id,name,value\n1,Alice,100\n2,Bob,200\n3,Charlie,300\n"
    csv_file = tmp_path / "test.csv"
    csv_file.write_text(csv_content)
    return str(csv_file)


@pytest.fixture
def sample_json(tmp_path):
    """Create a sample JSON file."""
    import json
    data = [
        {"id": 1, "name": "Alice", "score": 95.5},
        {"id": 2, "name": "Bob", "score": 87.0},
    ]
    json_file = tmp_path / "test.json"
    json_file.write_text(json.dumps(data))
    return str(json_file)


class TestCsvLoader:
    def test_load_csv(self, spark, config, sample_csv):
        loader = CsvLoader(spark, config)
        df = loader.load(sample_csv)

        assert df.count() == 3
        assert "id" in df.columns
        assert "name" in df.columns
        assert "_ingested_at" in df.columns
        assert "_source_file" in df.columns

    def test_supported_extensions(self, spark, config):
        loader = CsvLoader(spark, config)
        assert ".csv" in loader.supported_extensions()
        assert ".tsv" in loader.supported_extensions()


class TestJsonLoader:
    def test_load_json(self, spark, config, sample_json):
        loader = JsonLoader(spark, config)
        df = loader.load(sample_json)

        assert df.count() == 2
        assert "name" in df.columns
        assert "_ingested_at" in df.columns


class TestIngestionEngine:
    def test_ingest_csv(self, spark, config, sample_csv):
        engine = IngestionEngine(spark, config)
        df = engine.ingest(sample_csv)

        assert df.count() == 3
        assert "_ingested_at" in df.columns

    def test_ingest_json(self, spark, config, sample_json):
        engine = IngestionEngine(spark, config)
        df = engine.ingest(sample_json)

        assert df.count() == 2

    def test_unsupported_format(self, spark, config, tmp_path):
        engine = IngestionEngine(spark, config)
        bad_file = tmp_path / "test.xyz"
        bad_file.write_text("garbage")

        with pytest.raises(ValueError, match="Unsupported file format"):
            engine.ingest(str(bad_file))
