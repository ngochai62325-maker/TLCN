"""Lưu trữ metadata chạy pipeline, snapshot, checkpoint và khóa nguồn trên PostgreSQL."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
from typing import Any, Dict, List, Optional

import psycopg2
from psycopg2.extras import DictCursor


class MetadataRepository:
    def __init__(self, connection_string: Optional[str] = None):
        raw = connection_string or os.environ.get(
            "INGESTION_DB_URL", "postgresql://airflow:airflow@localhost:5432/airflow"
        )
        if raw.startswith("postgresql+psycopg2://"):
            raw = raw.replace("postgresql+psycopg2://", "postgresql://", 1)
        self.connection_string = raw

    def _get_connection(self):
        return psycopg2.connect(self.connection_string)

    def initialize(self) -> None:
        sql_path = os.path.join(os.path.dirname(__file__), "init_db.sql")
        with open(sql_path, "r", encoding="utf-8") as f:
            sql = f.read()
        with contextlib.closing(self._get_connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute(sql)

    @staticmethod
    def _derive_lock_key(source_id: str) -> int:
        if not source_id or not str(source_id).strip():
            raise ValueError("Concurrency control failure: source_id cannot be null or empty.")
        digest = hashlib.sha256(source_id.encode("utf-8")).digest()
        return int.from_bytes(digest[:8], byteorder="big", signed=True)

    @contextlib.contextmanager
    def source_lock(self, source_id: str):
        """Khóa nguồn theo session PostgreSQL để tránh 2 tiến trình ghi trùng cùng lúc."""
        lock_key = self._derive_lock_key(source_id)
        conn = self._get_connection()
        locked = False
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_try_advisory_lock(%s)", (lock_key,))
                locked = cur.fetchone()[0]
            if not locked:
                raise RuntimeError(
                    f"LockAcquisitionError: Could not acquire advisory lock for source '{source_id}'."
                )
            yield
        finally:
            if locked:
                try:
                    with conn.cursor() as cur:
                        cur.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
                except Exception:
                    pass
            try:
                conn.close()
            except Exception:
                pass

    def create_run(self, run_id: str, source_id: str, load_type: str, started_at: Any) -> None:
        sql = """
            INSERT INTO ingestion.ingestion_runs (run_id, source_id, load_type, started_at, source_metadata)
            VALUES (%s, %s, %s, %s, '{}'::jsonb)
        """
        with contextlib.closing(self._get_connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute(sql, (run_id, source_id, load_type, started_at))

    def complete_run(
        self,
        run_id: str,
        status: str,
        records_extracted: int,
        records_quarantined: int,
        chunks_processed: int,
        chunks_total: int,
        completed_at: Any,
        artifact_uri: Optional[str] = None,
        manifest_uri: Optional[str] = None,
        checksum: Optional[str] = None,
        error_message: Optional[str] = None,
        error_type: Optional[str] = None,
        source_metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        sql = """
            UPDATE ingestion.ingestion_runs
            SET status = %s, records_extracted = %s, records_quarantined = %s,
                chunks_processed = %s, chunks_total = %s, completed_at = %s,
                artifact_uri = %s, manifest_uri = %s, checksum = %s,
                error_message = %s, error_type = %s,
                source_metadata = COALESCE(source_metadata, '{}'::jsonb) || COALESCE(%s::jsonb, '{}'::jsonb)
            WHERE run_id = %s
        """
        meta_json = json.dumps(source_metadata) if source_metadata else None
        with contextlib.closing(self._get_connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute(
                    sql,
                    (
                        status, records_extracted, records_quarantined, chunks_processed,
                        chunks_total, completed_at, artifact_uri, manifest_uri, checksum,
                        error_message, error_type, meta_json, run_id,
                    ),
                )

    def get_run(self, run_id: str) -> Optional[Dict[str, Any]]:
        with contextlib.closing(self._get_connection()) as conn:
            with conn.cursor(cursor_factory=DictCursor) as cur:
                cur.execute("SELECT * FROM ingestion.ingestion_runs WHERE run_id = %s", (run_id,))
                row = cur.fetchone()
                return dict(row) if row else None

    def get_latest_run(self, source_id: str, exclude_run_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
        sql = """
            SELECT * FROM ingestion.ingestion_runs
            WHERE source_id = %s AND (%s IS NULL OR run_id <> %s)
            ORDER BY started_at DESC LIMIT 1
        """
        with contextlib.closing(self._get_connection()) as conn:
            with conn.cursor(cursor_factory=DictCursor) as cur:
                cur.execute(sql, (source_id, exclude_run_id, exclude_run_id))
                row = cur.fetchone()
                return dict(row) if row else None

    def save_snapshot(
        self,
        source_id: str,
        checksum: str,
        size_bytes: int,
        retrieved_at: Any,
        run_id: str,
        status: str,
        source_uri: Optional[str] = None,
        etag: Optional[str] = None,
        last_modified: Optional[str] = None,
    ) -> int:
        sql = """
            INSERT INTO ingestion.source_snapshots
            (source_id, checksum, size_bytes, retrieved_at, run_id, status, source_uri, etag, last_modified)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id
        """
        with contextlib.closing(self._get_connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute(sql, (source_id, checksum, size_bytes, retrieved_at, run_id, status, source_uri, etag, last_modified))
                return cur.fetchone()[0]

    def get_latest_snapshot(self, source_id: str, status: str = "SUCCESS") -> Optional[Dict[str, Any]]:
        sql = "SELECT * FROM ingestion.source_snapshots WHERE source_id = %s AND status = %s ORDER BY retrieved_at DESC LIMIT 1"
        with contextlib.closing(self._get_connection()) as conn:
            with conn.cursor(cursor_factory=DictCursor) as cur:
                cur.execute(sql, (source_id, status))
                row = cur.fetchone()
                return dict(row) if row else None

    def find_snapshot_by_checksum(self, source_id: str, checksum: str) -> Optional[Dict[str, Any]]:
        sql = """
            SELECT * FROM ingestion.source_snapshots
            WHERE source_id = %s AND checksum = %s AND status = 'SUCCESS'
            ORDER BY retrieved_at DESC LIMIT 1
        """
        with contextlib.closing(self._get_connection()) as conn:
            with conn.cursor(cursor_factory=DictCursor) as cur:
                cur.execute(sql, (source_id, checksum))
                row = cur.fetchone()
                return dict(row) if row else None

    def save_checkpoint(
        self,
        source_id: str,
        run_id: str,
        batch_id: str,
        chunk_id: int,
        row_start: Optional[int] = None,
        row_end: Optional[int] = None,
        status: str = "PENDING",
        checksum: Optional[str] = None,
        error_message: Optional[str] = None,
    ) -> None:
        sql = """
            INSERT INTO ingestion.ingestion_checkpoints
            (source_id, run_id, batch_id, chunk_id, row_start, row_end, status, checksum, error_message)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source_id, run_id, chunk_id)
            DO UPDATE SET status = EXCLUDED.status, checksum = EXCLUDED.checksum,
                          error_message = EXCLUDED.error_message, updated_at = NOW()
        """
        with contextlib.closing(self._get_connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute(sql, (source_id, run_id, batch_id, chunk_id, row_start, row_end, status, checksum, error_message))

    def clear_checkpoints(self, source_id: str, run_id: str) -> None:
        with contextlib.closing(self._get_connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM ingestion.ingestion_checkpoints WHERE source_id = %s AND run_id = %s", (source_id, run_id))

    def persist_quarantine_diagnostic(self, diagnostic: Dict[str, Any]) -> int:
        identity = diagnostic["diagnostic_id"]
        with contextlib.closing(self._get_connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute("SELECT id FROM ingestion.dead_letter_records WHERE record_data->>'diagnostic_id' = %s", (identity,))
                row = cur.fetchone()
                if row:
                    return row[0]
                cur.execute(
                    """
                    INSERT INTO ingestion.dead_letter_records
                    (run_id, batch_id, source_id, error_type, error_code, error_message, stage, record_data, retryable)
                    VALUES (%s, %s, %s, %s, %s, %s, 'BRONZE_VALIDATION', %s, FALSE) RETURNING id
                    """,
                    (
                        diagnostic["run_id"],
                        diagnostic["batch_id"],
                        diagnostic["source_id"],
                        diagnostic["error_type"],
                        diagnostic["error_type"],
                        diagnostic["error_message"],
                        json.dumps(diagnostic),
                    ),
                )
                return cur.fetchone()[0]

    def save_dead_letter(
        self,
        run_id: str,
        batch_id: Optional[str],
        source_id: str,
        error_type: str,
        error_code: str,
        error_message: str,
        stage: str,
        record_data: Optional[Dict[str, Any]] = None,
        quarantine_uri: Optional[str] = None,
        retryable: bool = False,
        chunk_id: Optional[int] = None,
    ) -> None:
        sql = """
            INSERT INTO ingestion.dead_letter_records
            (run_id, batch_id, source_id, chunk_id, error_type, error_code, error_message, stage, record_data, quarantine_uri, retryable)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        with contextlib.closing(self._get_connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute(
                    sql,
                    (run_id, batch_id, source_id, chunk_id, error_type, error_code, error_message, stage,
                     json.dumps(record_data) if record_data else None, quarantine_uri, retryable),
                )

    def get_dead_letters(self, source_id: Optional[str] = None, run_id: Optional[str] = None) -> List[Dict[str, Any]]:
        clauses, params = [], []
        if source_id:
            clauses.append("source_id = %s")
            params.append(source_id)
        if run_id:
            clauses.append("run_id = %s")
            params.append(run_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with contextlib.closing(self._get_connection()) as conn:
            with conn.cursor(cursor_factory=DictCursor) as cur:
                cur.execute(f"SELECT * FROM ingestion.dead_letter_records {where}", tuple(params))
                return [dict(r) for r in cur.fetchall()]
