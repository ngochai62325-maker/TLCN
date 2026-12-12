"""Kiểm thử phát hiện file nguồn lỗi và ghi chẩn đoán vào `dead_letter_records`."""

from unittest.mock import MagicMock
import pytest

from ingestion.core.enums import IngestionStatus, QuarantineErrorType
from ingestion.core.full_loader import FullLoader
from ingestion.reliability.bronze_quality_validator import BronzeQualityValidator, ValidationResult
from ingestion.reliability.quarantine_manager import QuarantineManager, QuarantinePersistenceError


def test_validator_catches_empty_and_schema_drift(tmp_path):
    empty = tmp_path / "empty.csv"
    empty.write_bytes(b"")
    res_empty = BronzeQualityValidator().validate_file(str(empty))
    assert not res_empty.is_valid and res_empty.error_type == QuarantineErrorType.EMPTY_FILE

    bad_cols = tmp_path / "bad.csv"
    bad_cols.write_text("wrong\n1\n", encoding="utf-8")
    res_schema = BronzeQualityValidator().validate_file(str(bad_cols), expected_columns=["year"])
    assert not res_schema.is_valid and res_schema.error_type == QuarantineErrorType.SCHEMA_DRIFT
    assert res_schema.schema_diff == {"missing_columns": ["year"]}

    bom_csv = tmp_path / "bom_case.csv"
    bom_csv.write_bytes(b"\xef\xbb\xbf Year , Value \n2024,10\n")
    res_ok = BronzeQualityValidator().validate_file(str(bom_csv), expected_columns=["year", "VALUE"])
    assert res_ok.is_valid


def test_quarantine_manager_and_full_loader_block_bad_input(tmp_path, sample_source_config):
    raw = tmp_path / "empty.csv"
    raw.write_bytes(b"")
    sample_source_config.local_path = str(raw)

    repo, writer, adapter = MagicMock(), MagicMock(), MagicMock()
    repo.persist_quarantine_diagnostic.return_value = 17
    res = FullLoader(adapter, metadata_repo=repo, bronze_writer=writer).execute(sample_source_config, "r1", "b1")
    assert res.status == IngestionStatus.FAILED
    assert res.source_metadata["diagnostic_uri"] == "postgresql://ingestion.dead_letter_records/17"
    writer.write_chunk.assert_not_called()
    adapter.extract_full.assert_not_called()


def test_quarantine_persistence_error_propagates(tmp_path):
    repo = MagicMock()
    repo.persist_quarantine_diagnostic.side_effect = OSError("db offline")
    with pytest.raises(QuarantinePersistenceError, match="db offline"):
        QuarantineManager(repo).quarantine_artifact(
            "nso", str(tmp_path / "missing.csv"),
            ValidationResult(False, QuarantineErrorType.CORRUPT_FILE, "missing"),
            run_id="r1",
        )
