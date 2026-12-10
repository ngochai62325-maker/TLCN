"""Kiểm thử xử lý lỗi an toàn trong FullLoader và IngestionEngine."""

from datetime import datetime, timezone
from unittest.mock import MagicMock
import pandas as pd

from ingestion.core.enums import IngestionStatus
from ingestion.core.full_loader import FullLoader
from ingestion.core.ingestion_engine import IngestionEngine
from ingestion.core.result import DataChunk, IngestionResult


def test_full_loader_fails_cleanly_on_writer_or_db_error(tmp_path, sample_source_config):
    raw = tmp_path / "raw.csv"
    raw.write_text("id,date,value\n1,2024-01-01,0\n", encoding="utf-8")
    sample_source_config.local_path = str(raw)

    adapter, repo, writer = MagicMock(), MagicMock(), MagicMock()
    repo.find_snapshot_by_checksum.return_value = None
    adapter.extract_full.return_value = iter([DataChunk(0, pd.DataFrame({"id": [1]}), 0, 0, 1)])
    writer.write_chunk.side_effect = RuntimeError("write failed")

    res = FullLoader(adapter, metadata_repo=repo, bronze_writer=writer).execute(sample_source_config, "r1", "b1")
    assert res.status == IngestionStatus.FAILED and "write failed" in res.error_message
    repo.save_snapshot.assert_not_called()


def test_engine_returns_failed_if_metadata_unavailable(sample_source_config):
    repo, registry = MagicMock(), MagicMock()
    registry.get_source.return_value = sample_source_config
    repo.create_run.side_effect = RuntimeError("postgres down")

    engine = IngestionEngine(registry=registry, metadata_repo=repo, bronze_writer=MagicMock())
    res = engine.run(sample_source_config.source_id)
    assert res.status == IngestionStatus.FAILED and "postgres down" in res.error_message
