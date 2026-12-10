"""Kiểm thử FullLoader: nạp thành công, bỏ qua trùng lặp (SKIPPED), ép chạy lại và xử lý lỗi."""

from unittest.mock import MagicMock
import pandas as pd

from ingestion.core.enums import IngestionStatus
from ingestion.core.full_loader import FullLoader
from ingestion.core.result import DataChunk


def _chunks(n=2):
    df = pd.DataFrame({"id": [1, 2], "value": [10, 20]})
    return [DataChunk(chunk_id=i, data=df, row_start=i * 2, row_end=i * 2 + 1, record_count=2) for i in range(n)]


def test_full_loader_success_and_writes_chunks(tmp_path, sample_source_config):
    raw = tmp_path / "raw.csv"
    raw.write_text("id,date,value\n1,2024-01-01,10\n", encoding="utf-8")
    sample_source_config.local_path = str(raw)

    adapter, repo, writer = MagicMock(), MagicMock(), MagicMock()
    adapter.extract_full.return_value = iter(_chunks(2))
    repo.find_snapshot_by_checksum.return_value = None
    writer.verify_run.return_value = {"snapshot_id": "101", "rows": 4}

    res = FullLoader(adapter, metadata_repo=repo, bronze_writer=writer).execute(sample_source_config, "run_1", "batch_1")
    assert res.status == IngestionStatus.SUCCESS
    assert res.records_extracted == 4
    assert res.chunks_processed == 2
    assert writer.write_chunk.call_count == 2
    repo.save_snapshot.assert_called_once()
    repo.clear_checkpoints.assert_called_once_with("test_source", "run_1")


def test_full_loader_idempotent_skip_and_force_reprocess(tmp_path, sample_source_config):
    raw = tmp_path / "raw.csv"
    raw.write_text("id,date,value\n1,2024-01-01,10\n", encoding="utf-8")
    sample_source_config.local_path = str(raw)

    adapter, repo, writer = MagicMock(), MagicMock(), MagicMock()
    repo.find_snapshot_by_checksum.return_value = {"run_id": "old_run", "status": "SUCCESS"}
    repo.get_run.return_value = {"run_id": "old_run", "status": "SUCCESS", "records_extracted": 4}

    loader = FullLoader(adapter, metadata_repo=repo, bronze_writer=writer)
    skipped = loader.execute(sample_source_config, "run_2", "batch_2")
    assert skipped.status == IngestionStatus.SKIPPED
    writer.write_chunk.assert_not_called()

    adapter.extract_full.return_value = iter(_chunks(1))
    forced = loader.execute(sample_source_config, "run_3", "batch_3", force_reprocess=True)
    assert forced.status == IngestionStatus.SUCCESS
    assert writer.write_chunk.call_count == 1


def test_full_loader_returns_failed_on_adapter_error(tmp_path, sample_source_config):
    raw = tmp_path / "raw.csv"
    raw.write_text("id,date,value\n1,2024-01-01,10\n", encoding="utf-8")
    sample_source_config.local_path = str(raw)

    adapter, repo = MagicMock(), MagicMock()
    repo.find_snapshot_by_checksum.return_value = None
    adapter.extract_full.side_effect = ValueError("Read error")

    res = FullLoader(adapter, metadata_repo=repo).execute(sample_source_config, "run_4", "batch_4")
    assert res.status == IngestionStatus.FAILED
    assert "Read error" in res.error_message
