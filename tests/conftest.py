"""Cấu hình pytest dùng chung và tách biệt test cần PySpark/Airflow runtime (--with-runtime)."""

from unittest.mock import MagicMock
import pytest

from ingestion.core.config import ReadinessConfig, RetryConfig, SourceConfig
from ingestion.core.enums import ArtifactFormat, LoadStrategy, SourceType

RUNTIME_UNIT_FILES = {
    "test_dag_structure.py",
    "test_local_nine_dags.py",
    "test_silver_quarantine.py",
    "test_silver_merge_engine.py",
    "test_silver_quality_engine.py",
    "test_faostat_nso_transformers.py",
    "test_silver_transformers.py",
    "test_usda_milling_rate.py",
    "test_usda_psd_transformer.py",
}


def pytest_addoption(parser):
    parser.addoption("--with-runtime", action="store_true", default=False, help="Run Spark/Airflow runtime tests")


def pytest_ignore_collect(collection_path, config):
    parts = collection_path.parts
    is_runtime = "integration" in parts or ("unit" in parts and collection_path.name in RUNTIME_UNIT_FILES)
    return bool(is_runtime and not config.getoption("--with-runtime"))


@pytest.fixture
def sample_retry_config():
    return RetryConfig(max_attempts=3, initial_delay_seconds=0.1, max_delay_seconds=1.0, jitter=False)


@pytest.fixture
def sample_readiness_config():
    return ReadinessConfig(require_http_200=True, min_file_size_bytes=0)


@pytest.fixture
def sample_source_config(sample_retry_config, sample_readiness_config, tmp_path):
    return SourceConfig(
        source_id="test_source",
        provider="test_provider",
        dataset="test_dataset",
        source_type=SourceType.LOCAL_FILE,
        load_strategy=LoadStrategy.FULL,
        format=ArtifactFormat.CSV,
        local_path=str(tmp_path / "test.csv"),
        chunk_size=1000,
        encoding="utf-8",
        readiness=sample_readiness_config,
        retry=sample_retry_config,
        expected_columns=["id", "date", "value"],
        adapter_class="ingestion.adapters.faostat_bulk_adapter.FaostatBulkAdapter",
    )


@pytest.fixture
def mock_metadata_repo():
    return MagicMock()


@pytest.fixture
def mock_minio_storage():
    return MagicMock()


@pytest.fixture
def tmp_data_dir(tmp_path):
    d = tmp_path / "data"
    d.mkdir()
    return d


@pytest.fixture
def sample_csv_file(tmp_path):
    p = tmp_path / "test.csv"
    p.write_text("id,date,value\n1,2023-01-01,100\n2,2023-01-02,200\n", encoding="utf-8")
    return p
