"""Kiểm thử khóa tư vấn PostgreSQL (advisory lock) chống chạy đè cùng một nguồn."""

from unittest.mock import MagicMock, call
import pytest

from ingestion.storage.metadata_repository import MetadataRepository


def test_lock_key_is_deterministic_and_64bit():
    k1 = MetadataRepository._derive_lock_key("faostat_production")
    k2 = MetadataRepository._derive_lock_key("faostat_production")
    assert k1 == k2 and isinstance(k1, int)
    assert k1 != MetadataRepository._derive_lock_key("nso")
    for bad in (None, "", "   "):
        with pytest.raises(ValueError, match="Concurrency control failure"):
            MetadataRepository._derive_lock_key(bad)


def test_source_lock_acquire_and_release_on_exception():
    repo = MetadataRepository()
    mock_conn, mock_cur = MagicMock(), MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    repo._get_connection = MagicMock(return_value=mock_conn)
    mock_cur.fetchone.return_value = (True,)

    with pytest.raises(RuntimeError, match="boom"):
        with repo.source_lock("nso"):
            raise RuntimeError("boom")

    key = repo._derive_lock_key("nso")
    assert mock_cur.execute.call_args_list == [
        call("SELECT pg_try_advisory_lock(%s)", (key,)),
        call("SELECT pg_advisory_unlock(%s)", (key,)),
    ]
    mock_conn.close.assert_called_once()


def test_source_lock_contention_fails_fast():
    repo = MetadataRepository()
    mock_conn, mock_cur = MagicMock(), MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    repo._get_connection = MagicMock(return_value=mock_conn)
    mock_cur.fetchone.return_value = (False,)

    with pytest.raises(RuntimeError, match="LockAcquisitionError"):
        with repo.source_lock("nso"):
            pass
    assert mock_cur.execute.call_count == 1
    mock_conn.close.assert_called_once()
